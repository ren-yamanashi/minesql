import type { Visit } from "../../operate/simulate/trace";
import {
  type Body,
  currentLsn,
  dirtyPages,
  type Disk,
  type DiskPage,
  type Memory,
  type Page,
  type PageId,
  pageName,
  pageThen,
  seenPage,
  syncedLsn,
} from "../server";
import { sync } from "./redo";
import type { Trace } from "./trace";

const pagesThen = (pages: readonly PageId[], word: string): string =>
  pages.length === 1 ? pageThen(pages[0], word) : `ダーティーページ ${pages.length} 枚${word}`;

/** Synchronizes the redo log up to the newest change of the pages, and writes their copies to the doublewrite file. */
function prepareWrite(trace: Trace, pages: readonly PageId[], path?: Visit[]): void {
  const lsn = Math.max(...pages.map((id) => seenPage(trace.server, id).lsn));
  const isSynced = lsn <= syncedLsn(trace.disk);
  sync(trace, lsn);
  trace.show({
    path,
    text: `ページより先に、redo ログを LSN ${lsn} まで同期する`,
    note: isSynced
      ? "この LSN までの同期は、もう済んでいる"
      : `LSN ${lsn} は、書き出すページの Page LSN の中で最も大きい。ページに入っている変更の redo ログは、必ず先にディスクに届く`,
    rules: ["wal-before-page"],
    focus: { pages, parts: ["redo", "log"] },
  });
  const contentOf = (id: PageId): Page => {
    const { lsn: pageLsn, body } = seenPage(trace.server, id);
    return { lsn: pageLsn, body };
  };
  trace.setDisk({ copies: pages.map((page) => ({ page, content: contentOf(page) })) });
  trace.show({
    text: `${pagesThen(pages, "のコピーを")}、ダブルライトファイルに書く`,
    note: "データファイルへ書いている途中で止まっても、このコピーからページを直せる",
    rules: ["all-through-doublewrite"],
    focus: { pages, parts: ["copies"] },
  });
}

export function writePages(trace: Trace, pages: readonly PageId[], path?: Visit[]): void {
  prepareWrite(trace, pages, path);
  const files: Disk["pages"] = { ...trace.disk.pages };
  const buffer: Memory["pages"] = { ...trace.memory.pages };
  for (const id of pages) {
    const { lsn, body } = seenPage(trace.server, id);
    files[id] = { lsn, body, isTorn: false };
    buffer[id] = { lsn, body };
  }
  trace.setDisk({ pages: files });
  trace.setMemory({ pages: buffer });
  trace.show({
    text: `${pagesThen(pages, "を")}、データファイルに書く`,
    note: "ディスクとメモリのページが同じになり、ダーティーページではなくなる",
    rules: ["all-through-doublewrite"],
    focus: { pages, files: pages },
  });
}

export function writePage(trace: Trace, page: PageId): string {
  writePages(trace, [page]);
  return `データファイルの${page === "header" ? "" : " "}${pageThen(page, "は")}、Page LSN ${trace.disk.pages[page].lsn} になった`;
}

/** What the page holds when its write stops halfway. Only its first row is the new one. */
function tornBody(old: Body, next: Body): Body {
  if (old.kind !== "data" || next.kind !== "data") return old;
  const [[row, value]] = Object.entries(next.rows);
  return { ...old, rows: { ...old.rows, [row]: value } };
}

/** Writes the page halfway, as a crash in the middle of the write leaves it. */
export function tearPage(trace: Trace, page: PageId): void {
  prepareWrite(trace, [page]);
  const { lsn, body } = seenPage(trace.server, page);
  const torn: DiskPage = { lsn, body: tornBody(trace.disk.pages[page].body, body), isTorn: true };
  trace.setDisk({ pages: { ...trace.disk.pages, [page]: torn } });
}

/** The LSN from which a crash recovery would need the redo log. */
export function checkpointCandidate({ disk, memory }: Pick<Trace, "disk" | "memory">): number {
  const firsts = dirtyPages(memory).map((id) => memory.pages[id]?.firstLsn ?? Infinity);
  return Math.min(currentLsn(disk, memory), ...firsts);
}

export function writeCheckpoint(trace: Trace): string {
  const candidate = checkpointCandidate(trace);
  const first = dirtyPages(trace.memory).find((id) => trace.memory.pages[id]?.firstLsn === candidate);
  trace.setDisk({ checkpoint: candidate });
  trace.show({
    text: `チェックポイントの LSN を ${candidate} にする`,
    note:
      first === undefined
        ? "ダーティーページが無いので、今の LSN にする。どの変更も、データファイルに届いている"
        : `ダーティーページのうち、最も古い変更を持つのは「${pageName(first)}」。その変更より前の redo ログは、起動のときに要らない`,
    rules: ["checkpoint-candidate", "write-checkpoint"],
    focus: { pages: first === undefined ? [] : [first], parts: ["checkpoint"] },
  });
  return `次の起動は、LSN ${candidate} から redo ログを読む`;
}
