import { visits } from "../../operate/simulate/trace";
import { blockOf, type CopyFile, evict, type Pool, setBlock } from "../pool";
import { BATCH_PAGES } from "../scale";
import type { Trace } from "./trace";

const WRITE = "write-page";
const BATCH = "batch-write";
const SINGLE = "single-page-flush";

type Written = { page: number; lsn: number };

/** The blocks whose pages the page cleaner has stacked for one write to a doublewrite file. */
export type Batch = { from: CopyFile; ids: number[] };

function written(pool: Pool, id: number): Written {
  const { page, newestLsn } = blockOf(pool, id);
  if (page === undefined || newestLsn === undefined) throw new Error(`block ${id} has nothing to write`);
  return { page, lsn: newestLsn };
}

const latched = (pool: Pool, id: number): Pool => setBlock(pool, id, { latch: "SX", io: "write" });
const synced = (pool: Pool, lsn: number): Pool => ({ ...pool, redoSynced: Math.max(pool.redoSynced, lsn) });
const copied = (pool: Pool, file: CopyFile, copies: readonly Written[]): Pool => ({
  ...pool,
  copies: { ...pool.copies, [file]: copies },
});
const stored = (pool: Pool, { page, lsn }: Written): Pool => ({ ...pool, disk: { ...pool.disk, [page]: lsn } });
const cleaned = (pool: Pool, id: number): Pool => ({
  ...setBlock(pool, id, { latch: undefined, io: "none", oldestLsn: undefined }),
  flush: pool.flush.filter((one) => one !== id),
});

const SX_NOTE = "SX ラッチは S ラッチと両立するので、書き出しの間もほかのスレッドはページを読める";
const redoNote = (lsn: number): string =>
  `redo ログを LSN ${lsn} までディスクに書く。ディスク上のページが redo ログより先に進まないようにするため`;
const COPY_NOTE = "データファイルへの書き込みが途中で止まっても、このコピーからページを直せる";

/** Writes the pages of the batch to the doublewrite file and then to the data file, and empties the batch. */
function writeBatch(trace: Trace, batch: Batch): void {
  const ids = [...batch.ids];
  const pages = ids.map((id) => written(trace.pool, id));
  const numbers = pages.map(({ page }) => page);
  const list = numbers.join("、");
  const isLru = batch.from === "lru";
  batch.ids = [];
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
  trace.pool = pages.reduce(stored, trace.pool);
  trace.show({
    path: [...visits(WRITE, "write-data"), ...visits(BATCH, "is-direct:yes", "write-pages")],
    note: `このシミュレーションは O_DIRECT が使える環境を動かすので、ダブルライトファイルを同期せずに進む。データファイルのページ ${list} が、ブロックと同じ内容になる`,
    focus: { blocks: ids, pages: numbers },
  });
  trace.pool = ids.reduce(cleaned, trace.pool);
  trace.show({
    path: visits(WRITE, "clean"),
    note: `ページ ${list} は、ディスクと同じ内容になった。ブロックの SX ラッチも解放する`,
    rules: [{ rule: "clean-after-write" }],
    focus: { blocks: ids, parts: ["flush"] },
  });
  if (!isLru) {
    trace.show({
      path: visits(WRITE, "is-lru:no"),
      note: `フラッシュリストからの書き出しなので、ブロック ${ids.join("、")} は LRU リストに残る`,
      focus: { blocks: ids },
    });
    return;
  }
  trace.pool = ids.reduce((pool, id) => evict(pool, id, "free"), trace.pool);
  trace.show({
    path: visits(WRITE, "is-lru:yes", "to-free"),
    note: `ブロック ${ids.join("、")} からページ ${list} を外し、ページテーブルからも削除する`,
    rules: [{ rule: "free-removes-from-table" }],
    focus: { blocks: ids, parts: ["free", "table"] },
  });
}

/** Stacks the page of a dirty block on the batch as the page cleaner does, and writes the batch once it is full. */
export function stackPage(trace: Trace, batch: Batch, id: number, isBrief: boolean): void {
  const page = written(trace.pool, id);
  // Whether the batch is full is known only with the next page, or at the end of the write
  const stack = visits(BATCH, ...(batch.ids.length === 0 ? [] : ["is-full:no"]), "stack");
  const redo = batch.ids.length === 0 ? visits(WRITE, "sync-redo") : [];
  batch.ids = [...batch.ids, id];
  const stacked = `バッチには、ページ ${batch.ids.map((one) => blockOf(trace.pool, one).page).join("、")} がある。ダブルライトファイルにもデータファイルにも、まだ書かない`;
  if (isBrief) {
    trace.pool = synced(latched(trace.pool, id), page.lsn);
    trace.show({
      path: [...redo, ...stack],
      text: `ページ ${page.page} も SX ラッチを取り、redo ログを同期して、バッチに積む`,
      note: stacked,
      focus: { blocks: batch.ids, parts: ["redo"] },
    });
  } else {
    trace.pool = latched(trace.pool, id);
    trace.show({
      text: "ブロックの SX ラッチを取り、I/O の状態を書き出し中にする",
      note: SX_NOTE,
      rules: [{ rule: "flush-latch" }],
      focus: { blocks: [id] },
    });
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
  trace.pool = synced(latched(trace.pool, id), page.lsn);
  trace.show({
    text: "ブロックの SX ラッチを取り、redo ログをページの最新の変更の LSN までディスクに書く",
    note: redoNote(page.lsn),
    rules: [{ rule: "flush-latch" }, { rule: "wal-before-page" }],
    focus: { blocks: [id], parts: ["redo"] },
  });
  trace.pool = copied(trace.pool, "lru", [page]);
  trace.show({
    path: visits(SINGLE, "write-copy"),
    note: `LRU の末尾からの書き出し用のファイルにある、単一ページ用の枠へ書く。${COPY_NOTE}`,
    rules: [{ rule: "dblwr-single-slots" }],
    focus: { blocks: [id], parts: ["doublewrite-lru"] },
  });
  trace.pool = stored(trace.pool, page);
  trace.show({
    path: visits(SINGLE, "is-direct:yes", "write-page"),
    note: `データファイルのページ ${page.page} が、LSN ${page.lsn} までの変更を含む内容になる`,
    focus: { blocks: [id], pages: [page.page] },
  });
  trace.pool = evict(cleaned(trace.pool, id), id, "free");
  trace.show({
    text: "ブロックをクリーン化してフラッシュリストから除外し、フリーリストへ戻す",
    note: `ブロック ${id} からページ ${page.page} を外し、ページテーブルからも削除する`,
    rules: [{ rule: "clean-after-write" }, { rule: "free-removes-from-table" }],
    focus: { blocks: [id], parts: ["free", "table", "flush"] },
  });
}
