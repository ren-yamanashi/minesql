import type { RuleRef } from "../../operate/model-text";
import { visits } from "../../operate/simulate/trace";
import { blockOf, type CopyFile, evict, type Pool, setBlock } from "../pool";
import { BATCH_PAGES } from "../scale";
import { leaveWritten, readWritten, STAY, stayNote, stayText } from "./read-written";
import type { Trace } from "./trace";

const WRITE = "write-page";
const BATCH = "batch-write";
const SINGLE = "single-page-flush";

type Written = { page: number; lsn: number };

/** The blocks whose pages the page cleaner has stacked for one write to a doublewrite file. */
export type Batch = {
  from: CopyFile;
  ids: number[];
  /** Set where another thread reads the first of the pages while the batch is written. */
  isRead?: boolean;
};

function written(pool: Pool, id: number): Written {
  const { page, newestLsn } = blockOf(pool, id);
  if (page === undefined || newestLsn === undefined) throw new Error(`block ${id} has nothing to write`);
  return { page, lsn: newestLsn };
}

const latched = (pool: Pool, id: number): Pool => setBlock(pool, id, { latch: "SX" });
const writing = (pool: Pool, id: number): Pool => setBlock(pool, id, { io: "write" });
const synced = (pool: Pool, lsn: number): Pool => ({ ...pool, redoSynced: Math.max(pool.redoSynced, lsn) });
const copied = (pool: Pool, file: CopyFile, copies: readonly Written[]): Pool => ({
  ...pool,
  copies: { ...pool.copies, [file]: copies },
  unsynced: file,
});
const stored = (pool: Pool, { page, lsn }: Written): Pool => ({ ...pool, disk: { ...pool.disk, [page]: lsn } });
const cleaned = (pool: Pool, id: number): Pool => ({
  ...setBlock(pool, id, { io: "none", oldestLsn: undefined }),
  flush: pool.flush.filter((one) => one !== id),
});
// A block that another thread pinned while it was written still has the S latch of that thread
const unlatched = (pool: Pool, id: number): Pool =>
  setBlock(pool, id, { latch: blockOf(pool, id).pins > 0 ? "S" : undefined });

const SX_NOTE = "SX ラッチは S ラッチと両立するので、書き出しの間もほかのスレッドはページを読める";
const FROM_LRU = "rows.LRU の末尾からの書き出しと単一ページフラッシュ";
const FROM_FLUSH = "rows.フラッシュリストからの書き出し";
const RELEASE: RuleRef = { rule: "clean-after-write", part: "then.3" };
const FREED: RuleRef = { rule: "free-removes-from-table" };
const redoNote = (lsn: number): string =>
  `redo ログを LSN ${lsn} までディスクに書く。ディスク上のページが redo ログより先に進まないようにするため`;
const COPY_NOTE = "データファイルへの書き込みが途中で止まっても、このコピーからページを直せる";
const SYNC_NOTE = "同期の前にコピーを上書きすると、データファイルへの書き込みが途中で止まったページを直せなくなる";

/** Syncs the data file after the pages of a doublewrite file are written to it, which lets the next write use the place of their copies. */
function syncData(
  trace: Trace,
  file: CopyFile,
  pages: number[],
  place: "まとめ書き用の区画" | "単一ページ用の区画",
): void {
  trace.pool = { ...trace.pool, unsynced: undefined };
  trace.show({
    text: "データファイルを同期する",
    note: `同期が済んだので、ダブルライトファイルの${place === "まとめ書き用の区画" ? "この区画を次のバッチ" : "書いた場所を次のページ"}に使える。${SYNC_NOTE}`,
    rules: [{ rule: "dblwr-reuse", part: `rows.${place}` }, { rule: "sync-after-write" }],
    focus: { pages, parts: [`doublewrite-${file}`] },
  });
}

/** Writes the pages of the batch to the doublewrite file and then to the data file, and empties the batch. */
function writeBatch(trace: Trace, batch: Batch): void {
  const ids = [...batch.ids];
  const pages = ids.map((id) => written(trace.pool, id));
  const numbers = pages.map(({ page }) => page);
  const list = numbers.join("、");
  const isLru = batch.from === "lru";
  const read = batch.isRead ? ids[0] : undefined;
  batch.ids = [];
  batch.isRead = false;
  trace.pool = copied(trace.pool, batch.from, pages);
  trace.show({
    path: [...visits(WRITE, "write-copy"), ...visits(BATCH, "is-full:yes", "write-copies")],
    note: `${
      ids.length === BATCH_PAGES
        ? `バッチが ${BATCH_PAGES} ページで満杯になった`
        : "この書き出しで積むページはもう無く、書き出しの区切りが来た"
    }ので、ページ ${list} のコピーを、${isLru ? "LRU の末尾" : "フラッシュリスト"}からの書き出し用のファイルへ 1 度に書く。${COPY_NOTE}`,
    rules: [{ rule: "dblwr-files", part: isLru ? "rows.番号が奇数のファイル" : "rows.番号が偶数のファイル" }],
    focus: { blocks: ids, parts: [`doublewrite-${batch.from}`] },
  });
  if (read !== undefined) readWritten(trace, read);
  trace.pool = pages.reduce(stored, trace.pool);
  trace.show({
    path: [...visits(WRITE, "write-data"), ...visits(BATCH, "is-direct:yes", "write-pages")],
    note: `このシミュレーションは O_DIRECT が使える環境を動かすので、ダブルライトファイルを同期せずに進む。データファイルのページ ${list} が、ブロックと同じ内容になる`,
    focus: { blocks: ids, pages: numbers },
  });
  trace.pool = ids.reduce(cleaned, trace.pool);
  trace.show({
    path: visits(WRITE, "clean"),
    note: `ページ ${list} は、ディスクと同じ内容になった。I/O の状態は「なし」に戻る`,
    rules: [{ rule: "clean-after-write" }, { rule: "io-state-after-write" }],
    focus: { blocks: ids, parts: ["flush"] },
  });
  trace.pool = ids.reduce(unlatched, trace.pool);
  trace.show({
    path: visits(WRITE, "release-latch"),
    note: `SX ラッチは、クリーン化してフラッシュリストから除外した後に解放する${read === undefined ? "" : `。ブロック ${read} には、別のスレッドの S ラッチが残る`}`,
    rules: [RELEASE],
    focus: { blocks: ids },
  });
  if (!isLru) {
    trace.show({
      path: visits(WRITE, "is-lru:no"),
      note: `フラッシュリストからの書き出しなので、ブロック ${ids.join("、")} は LRU リストに残る`,
      focus: { blocks: ids },
    });
    syncData(trace, batch.from, numbers, "まとめ書き用の区画");
    return;
  }
  const stays = ids.filter((id) => blockOf(trace.pool, id).pins > 0);
  const freed = ids.filter((id) => !stays.includes(id));
  const freedPages = freed.map((id) => blockOf(trace.pool, id).page).join("、");
  const freedNote = `ブロック ${freed.join("、")} からページ ${freedPages} を外し、ページテーブルからも削除する`;
  trace.pool = freed.reduce((pool, id) => evict(pool, id, "free"), trace.pool);
  trace.show({
    path: visits(WRITE, "is-lru:yes", "to-free"),
    ...(stays.length > 0 && { text: stayText(stays, freed) }),
    note: [stays.length > 0 && stayNote(stays), freed.length > 0 && freedNote].filter(Boolean).join("。"),
    rules: [...(freed.length > 0 ? [FREED] : []), ...(stays.length > 0 ? [STAY] : [])],
    focus: { blocks: ids, parts: ["free", "table"] },
  });
  syncData(trace, batch.from, numbers, "まとめ書き用の区画");
  if (read !== undefined) leaveWritten(trace, read);
}

/** Stacks the page of a dirty block on the batch as the page cleaner does, and writes the batch once it is full. */
export function stackPage(trace: Trace, batch: Batch, id: number, isBrief: boolean): void {
  const page = written(trace.pool, id);
  // Whether the batch is full is known only with the next page, or at the end of the write
  const stack = visits(BATCH, ...(batch.ids.length === 0 ? [] : ["is-full:no"]), "stack");
  const redo = batch.ids.length === 0 ? visits(WRITE, "sync-redo") : [];
  batch.ids = [...batch.ids, id];
  const stacked = `バッチには、ページ ${batch.ids.map((one) => blockOf(trace.pool, one).page).join("、")} がある。ダブルライトファイルにもデータファイルにも、まだ書かない`;
  const isLru = batch.from === "lru";
  if (isBrief) {
    trace.pool = synced(writing(latched(trace.pool, id), id), page.lsn);
    trace.show({
      path: [...redo, ...stack],
      text: isLru
        ? `ページ ${page.page} も SX ラッチを取ってから I/O の状態を書き出し中にし、redo ログを同期して、バッチに積む`
        : `ページ ${page.page} も I/O の状態を書き出し中にしてから SX ラッチを取り、redo ログを同期して、バッチに積む`,
      note: stacked,
      focus: { blocks: batch.ids, parts: ["redo"] },
    });
  } else {
    const latch = {
      change: latched,
      text: "ブロックの SX ラッチを取る",
      note: SX_NOTE,
      rules: [{ rule: "flush-latch" }],
    };
    const io = {
      change: writing,
      text: "ブロックの I/O の状態を書き出し中にする",
      note: isLru
        ? "LRU の末尾からの書き出しでは、SX ラッチを取ってから I/O の状態を変える。Pin 中のブロックと SX ラッチが取れないブロックは、飛ばす"
        : "フラッシュリストからの書き出しでは、SX ラッチを取る前に I/O の状態を変える。SX ラッチがすぐに取れなければ、ダブルライトのバッチに積んだページを書き出してから、取れるまで待つ",
      rules: [{ rule: "flush-latch-wait", part: isLru ? FROM_LRU : FROM_FLUSH }],
    };
    // Only a write from the flush list marks the block as being written before it has the latch
    for (const { change, ...frame } of isLru ? [latch, io] : [io, latch]) {
      trace.pool = change(trace.pool, id);
      trace.show({ ...frame, focus: { blocks: [id] } });
    }
    trace.pool = synced(trace.pool, page.lsn);
    trace.show({
      path: redo,
      text: "redo ログを同期する",
      note: redoNote(page.lsn),
      rules: [{ rule: "wal-before-page" }],
      focus: { blocks: [id], parts: ["redo"] },
    });
    trace.show({
      path: stack,
      text: `ページ ${page.page} をメモリ上のバッチに積む`,
      note: stacked,
      rules: [{ rule: "all-through-doublewrite" }],
      focus: { blocks: batch.ids },
    });
  }
  if (batch.ids.length === BATCH_PAGES) writeBatch(trace, batch);
}

/** Writes the pages left on the batch, at the end of a write from the tail of the LRU list or of the flush list. */
export function endBatch(trace: Trace, batch: Batch): void {
  if (batch.ids.length > 0) writeBatch(trace, batch);
}

/** Writes the page of a dirty block as the thread that waits for a free block does, and frees the block. */
export function flushSinglePage(trace: Trace, id: number): void {
  const page = written(trace.pool, id);
  trace.pool = latched(trace.pool, id);
  trace.show({
    text: "ブロックの SX ラッチを取る",
    note: `単一ページフラッシュでは、SX ラッチを取ってから I/O の状態を書き出し中にする。${SX_NOTE}`,
    rules: [{ rule: "flush-latch" }, { rule: "flush-latch-wait", part: FROM_LRU }],
    focus: { blocks: [id] },
  });
  trace.pool = synced(writing(trace.pool, id), page.lsn);
  trace.show({
    text: "I/O の状態を書き出し中にし、redo ログをページの最新の変更の LSN までディスクに書く",
    note: redoNote(page.lsn),
    rules: [{ rule: "wal-before-page" }],
    focus: { blocks: [id], parts: ["redo"] },
  });
  trace.pool = copied(trace.pool, "lru", [page]);
  trace.show({
    path: visits(SINGLE, "write-copy"),
    note: `LRU の末尾からの書き出し用のファイルにある、単一ページ用の区画へ書く。${COPY_NOTE}`,
    rules: [{ rule: "dblwr-single-slots" }],
    focus: { blocks: [id], parts: ["doublewrite-lru"] },
  });
  trace.pool = stored(trace.pool, page);
  trace.show({
    path: visits(SINGLE, "is-direct:yes", "write-page"),
    note: `データファイルのページ ${page.page} が、LSN ${page.lsn} までの変更を含む内容になる`,
    focus: { blocks: [id], pages: [page.page] },
  });
  syncData(trace, "lru", [page.page], "単一ページ用の区画");
  trace.pool = cleaned(trace.pool, id);
  trace.show({
    text: "ブロックをクリーン化し、フラッシュリストから除外する",
    note: `ページ ${page.page} は、ディスクと同じ内容になった。I/O の状態は「なし」に戻る`,
    rules: [{ rule: "clean-after-write" }, { rule: "io-state-after-write" }],
    focus: { blocks: [id], parts: ["flush"] },
  });
  trace.pool = evict(unlatched(trace.pool, id), id, "free");
  trace.show({
    text: "ブロックの SX ラッチを解放し、フリーリストへ戻す",
    note: `SX ラッチは、クリーン化してフラッシュリストから除外した後に解放する。続けて、ブロック ${id} からページ ${page.page} を外し、ページテーブルからも削除する`,
    rules: [RELEASE, { rule: "free-removes-from-table" }],
    focus: { blocks: [id], parts: ["free", "table"] },
  });
}
