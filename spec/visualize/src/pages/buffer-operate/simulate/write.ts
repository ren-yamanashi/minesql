import { visits } from "../../operate/simulate/trace";
import { blockOf, evict, type Pool, setBlock } from "../pool";
import type { Trace } from "./trace";

const WRITE = "write-page";
const SINGLE = "single-page-flush";

type Written = { page: number; lsn: number };

function written(pool: Pool, id: number): Written {
  const { page, newestLsn } = blockOf(pool, id);
  if (page === undefined || newestLsn === undefined) throw new Error(`block ${id} has nothing to write`);
  return { page, lsn: newestLsn };
}

const latched = (pool: Pool, id: number): Pool => setBlock(pool, id, { latch: "SX", io: "write" });
const synced = (pool: Pool, lsn: number): Pool => ({ ...pool, redoSynced: Math.max(pool.redoSynced, lsn) });
const copied = (pool: Pool, copy: Written): Pool => ({ ...pool, copy });
const stored = (pool: Pool, { page, lsn }: Written): Pool => ({ ...pool, disk: { ...pool.disk, [page]: lsn } });
const cleaned = (pool: Pool, id: number): Pool => ({
  ...setBlock(pool, id, { latch: undefined, io: "none", oldestLsn: undefined }),
  flush: pool.flush.filter((one) => one !== id),
});

const SX_NOTE = "SX ラッチは S ラッチと両立するので、書き出しの間もほかのスレッドはページを読める";
const redoNote = (lsn: number): string =>
  `redo ログを LSN ${lsn} までディスクに書く。ディスク上のページが redo ログより先に進まないようにするため`;
const COPY_NOTE = "データファイルへの書き込みが途中で止まっても、この写しからページを直せる";

/** Writes the page of a dirty block as the page cleaner does, from the tail of the LRU list or of the flush list. */
export function writePage(trace: Trace, id: number, from: "lru" | "flush", isBrief: boolean): void {
  const page = written(trace.pool, id);
  const last = from === "lru" ? ["is-lru:yes", "to-free"] : ["is-lru:no"];
  const leave = (pool: Pool): Pool => (from === "lru" ? evict(pool, id, "free") : pool);
  if (isBrief) {
    trace.pool = leave(cleaned(stored(copied(synced(trace.pool, page.lsn), page), page), id));
    trace.show({
      path: visits(WRITE, "sync-redo", "write-copy", "write-data", "clean", ...last),
      text: `ページ ${page.page} も同じ手順で書き出す`,
      note:
        from === "lru"
          ? `ブロック ${id} はクリーンになり、フリーリストへ戻る`
          : `ブロック ${id} はクリーンになり、LRU リストに残る`,
      focus: { blocks: [id], pages: [page.page], parts: ["redo", "doublewrite"] },
    });
    return;
  }
  trace.pool = latched(trace.pool, id);
  trace.show({
    text: "ブロックの SX ラッチを取り、I/O の状態を書き出し中にする",
    note: SX_NOTE,
    rules: [{ rule: "flush-latch" }],
    focus: { blocks: [id] },
  });
  trace.pool = synced(trace.pool, page.lsn);
  trace.show({
    path: visits(WRITE, "sync-redo"),
    note: redoNote(page.lsn),
    rules: [{ rule: "wal-before-page" }],
    focus: { blocks: [id], parts: ["redo"] },
  });
  trace.pool = copied(trace.pool, page);
  trace.show({
    path: visits(WRITE, "write-copy"),
    note: COPY_NOTE,
    rules: [{ rule: "all-through-doublewrite" }],
    focus: { blocks: [id], parts: ["doublewrite"] },
  });
  trace.pool = stored(trace.pool, page);
  trace.show({
    path: visits(WRITE, "write-data"),
    note: `データファイルのページ ${page.page} が、LSN ${page.lsn} までの変更を含む内容になる`,
    focus: { blocks: [id], pages: [page.page] },
  });
  trace.pool = cleaned(trace.pool, id);
  trace.show({
    path: visits(WRITE, "clean"),
    note: `ブロック ${id} のページ ${page.page} は、ディスクと同じ内容になった`,
    rules: [{ rule: "clean-after-write" }],
    focus: { blocks: [id], parts: ["flush"] },
  });
  trace.pool = leave(trace.pool);
  trace.show(
    from === "lru"
      ? {
          path: visits(WRITE, ...last),
          note: `ブロック ${id} からページ ${page.page} を外し、ページテーブルからも削除する`,
          rules: [{ rule: "free-removes-from-table" }],
          focus: { blocks: [id], parts: ["free", "table"] },
        }
      : {
          path: visits(WRITE, ...last),
          note: `フラッシュリストからの書き出しなので、ブロック ${id} は LRU リストに残る`,
          focus: { blocks: [id] },
        },
  );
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
  trace.pool = copied(trace.pool, page);
  trace.show({
    path: visits(SINGLE, "write-copy"),
    note: COPY_NOTE,
    focus: { blocks: [id], parts: ["doublewrite"] },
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
