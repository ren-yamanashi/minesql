import { HASH_LIMIT, PAGE_BYTES, POOL_PAGES, RECORD, RESERVED_PAGES } from "../scale";
import {
  applyChange,
  dirtyPages,
  type DiskPage,
  endOf,
  type HashEntry,
  type LogRecord,
  type PageId,
  PAGES,
  pageThen,
  seenPage,
  syncedLsn,
} from "../server";
import type { Trace } from "./trace";
import { writePages } from "./write";

/** Writes the right copy over each torn page. */
export function repair(trace: Trace): void {
  const { pages } = trace.disk;
  const { copies = [] } = trace.memory;
  const torn = copies.filter(({ page }) => pages[page].isTorn);
  trace.show({
    text: "データファイルのページを、コピーと比べる",
    note:
      copies.length === 0
        ? "コピーは無いので、直すページも無い"
        : torn.length === 0
          ? "コピーのあるページは、どれもチェックサムが合うので、そのままにする"
          : `${torn.map(({ page }) => pageThen(page, "は")).join("、")}、チェックサムが合わない`,
    rules: ["compare-on-open"],
    focus: { files: copies.map(({ page }) => page), parts: ["work"] },
  });
  for (const { page, content } of torn) {
    const repaired: DiskPage = { ...content, isTorn: false };
    trace.setDisk({ pages: { ...trace.disk.pages, [page]: repaired } });
    trace.show({
      text: `${pageThen(page, "を")}、コピーで直す`,
      note: "redo ログレコードはページの一部の変更なので、破損したページには適用できない。先にページの全体を直しておく",
      rules: ["repair-from-copy"],
      focus: { files: [page], parts: ["work"] },
    });
  }
}

/** Divides the records into the mini-transactions that end before the redo log does, and the records after them.
 * The reading stops at `next` once the hash is over its limit, and leaves the records from there on unread. */
function parse(records: readonly LogRecord[]): { read: HashEntry[]; rest: LogRecord[]; next?: number } {
  const read: HashEntry[] = [];
  let rest: LogRecord[] = [];
  for (const record of records) {
    rest.push(record);
    if (!record.isAlone && record.page !== undefined) continue;
    const end = endOf(record);
    read.push(...rest.flatMap((one) => (one.page === undefined ? [] : [{ record: one, page: one.page, end }])));
    rest = [];
    if (read.length > HASH_LIMIT) return { read, rest, next: end };
  }
  return { read, rest };
}

/** Reads the redo log from the LSN into the hash, to its end or to the limit of the hash. Returns the LSN to read on from. */
function collect(trace: Trace, from: number): number | undefined {
  const { redo, checkpoint } = trace.disk;
  const { read, rest, next } = parse(redo.filter(({ start }) => start >= from));
  const isFirst = from === checkpoint;
  trace.setMemory({ hash: read });
  trace.show({
    text: `redo ログ${isFirst ? "を" : "の続きを"} LSN ${from} から読み、ページごとのハッシュに集める`,
    note:
      read.length === 0
        ? "適用する redo ログレコードは無い"
        : isFirst
          ? "チェックポイントより前の変更は、どれもデータファイルに届いているので読まない"
          : `LSN ${from} より前の変更は、もうデータファイルに届いている`,
    rules: [...(isFirst ? ["read-from-checkpoint"] : []), "collect-by-page"],
    focus: { parts: ["redo", "checkpoint", "work"] },
  });
  if (next !== undefined) {
    trace.show({
      text: "ハッシュの大きさが上限を超えたので、読むのを止める",
      note: `ハッシュに集めた redo ログレコードは ${read.length * RECORD} バイト。上限は、ページの大きさ ${PAGE_BYTES} バイト × (バッファプールのページ数 ${POOL_PAGES} − 空けておく分 ${RESERVED_PAGES}) の ${HASH_LIMIT * RECORD} バイト。空けておく分は、${POOL_PAGES} ページの半分と 256 ページの小さい方になる。集めた分を先にページに適用し、続きは LSN ${next} から読む`,
      rules: ["hash-full", "hash-limit", "hash-reserve"],
      focus: { parts: ["redo", "work"] },
    });
    return next;
  }
  if (rest.length === 0) return undefined;
  trace.setDisk({ redo: redo.filter((record) => !rest.includes(record)) });
  trace.show({
    text: "区切りまで読めなかった mini-transaction を捨てる",
    note: `この mini-transaction は適用しない。redo ログの続きは、LSN ${syncedLsn(trace.disk)} から書く`,
    rules: ["complete-mini-transaction-only", "resume-redo-writes"],
    focus: { parts: ["redo"] },
  });
  return undefined;
}

function applyTo(trace: Trace, id: PageId): void {
  const { hash = [], pages } = trace.memory;
  const { lsn: from, body: read } = seenPage(trace.server, id);
  let [lsn, body] = [from, read];
  let firstLsn: number | undefined;
  const judged = hash.map((entry): HashEntry => {
    const { record, page, end } = entry;
    if (page !== id || record.change === undefined) return entry;
    if (record.start < from) return { ...entry, fate: "skipped" };
    body = applyChange(body, record.change);
    lsn = end;
    firstLsn ??= record.start;
    return { ...entry, fate: "applied" };
  });
  trace.setMemory({ hash: judged, pages: { ...pages, [id]: { lsn, body, firstLsn } } });
  const count = (fate: HashEntry["fate"]) => judged.filter((one) => one.page === id && one.fate === fate).length;
  const [applied, skipped] = [count("applied"), count("skipped")];
  const notes = [
    ...(applied === 0 ? [] : [`開始 LSN が Page LSN 以上の ${applied} 個を適用する`]),
    ...(skipped === 0 ? [] : [`開始 LSN が Page LSN より小さい ${skipped} 個は、もうページに入っているので適用しない`]),
  ];
  trace.show({
    text:
      applied === 0
        ? `${pageThen(id, "を読む")}。適用する redo ログレコードは無い`
        : `${pageThen(id, "を読み")}、redo ログレコードを適用する`,
    note: `データファイルのページの Page LSN は ${from}。${notes.join("。")}`,
    rules: ["apply-by-page-lsn", ...(applied === 0 ? [] : ["applied-page-dirty"])],
    focus: { files: [id], pages: [id], parts: ["work"] },
  });
}

function applyHash(trace: Trace): void {
  const { hash = [] } = trace.memory;
  for (const id of PAGES.filter((one) => hash.some(({ page }) => page === one))) applyTo(trace, id);
}

/** Makes room in the memory for the rest of the redo log, which the hash could not take. */
function emptyHash(trace: Trace): void {
  const dirty = dirtyPages(trace.memory);
  if (dirty.length > 0) writePages(trace, dirty);
  trace.setMemory({ pages: {}, hash: [] });
  trace.show({
    text: "バッファプールとハッシュを空にする",
    note: `${dirty.length === 0 ? "書き出すダーティーページは無い。" : "適用した変更は、データファイルに届いた。"}空いたメモリで、redo ログの続きを読む`,
    rules: ["hash-full"],
    focus: { parts: ["work"] },
  });
}

/** Reads the redo log from the checkpoint to its end and applies it, in as many rounds as the limit of the hash makes. */
export function applyRedo(trace: Trace): void {
  let from: number | undefined = trace.disk.checkpoint;
  while (from !== undefined) {
    from = collect(trace, from);
    applyHash(trace);
    if (from !== undefined) emptyHash(trace);
  }
}
