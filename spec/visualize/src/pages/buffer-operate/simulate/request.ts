import { visits } from "../../operate/simulate/trace";
import {
  blockOf,
  evict,
  insertRead,
  isEvictable,
  isOld,
  moveToHead,
  readMovesMidpoint,
  setBlock,
  takeFree,
} from "../pool";
import { MOVE_AFTER, OLD_MIN_LENGTH, OLD_SECONDS, SCAN } from "../scale";
import { readAhead } from "./read-ahead";
import { MIDPOINT_MOVED, type Trace } from "./trace";
import { flushSinglePage } from "./write";

const FLOW = "request-page";
const steps = (...names: string[]) => visits(FLOW, ...names);

/** Gets a block without a page: from the free list, from a clean block at the tail, or by writing a dirty one. */
export function takeBlock(trace: Trace): number {
  if (trace.pool.free.length > 0) {
    const [id] = trace.pool.free;
    trace.pool = takeFree(trace.pool);
    trace.show({
      path: steps("has-free:yes"),
      note: `フリーリストの先頭のブロック ${id} を取り出す。ブロックの状態は「使う準備ができた」になる`,
      rules: [{ rule: "block-state", part: "rows.使う準備ができた" }],
      focus: { blocks: [id], parts: ["free"] },
    });
    return id;
  }
  trace.show({
    path: steps("has-free:no"),
    note: "フリーリストは空なので、LRU リストの末尾から、追い出せるブロックを探す",
    rules: [{ rule: "free-block-order" }],
    focus: { parts: ["free"] },
  });
  const tail = trace.pool.lru.slice(-SCAN).reverse();
  const clean = tail.find((id) => isEvictable(blockOf(trace.pool, id)));
  if (clean !== undefined) {
    const { page } = blockOf(trace.pool, clean);
    trace.pool = evict(trace.pool, clean, "ready");
    trace.show({
      path: steps("scan-clean:yes"),
      note: `ブロック ${clean} のページ ${page} はクリーンで、使用中でもないので追い出す。ページテーブルから削除し、ブロックを空ける`,
      rules: [
        { rule: "free-block-attempts", part: "rows.1 回目" },
        { rule: "page-table-entries", part: "rows.追い出すとき" },
      ],
      focus: { blocks: [clean], scanned: tail.slice(0, tail.indexOf(clean) + 1), parts: ["table"] },
    });
    return clean;
  }
  trace.show({
    path: steps("scan-clean:no"),
    note: `末尾の ${tail.length} 個はどれもダーティーで、ディスクに書くまで追い出せない`,
    rules: [
      { rule: "free-block-attempts", part: "rows.1 回目" },
      { rule: "evictable", part: "rows.3" },
    ],
    focus: { scanned: tail },
  });
  const [dirty] = tail;
  trace.pool = { ...trace.pool, isWoken: true };
  trace.show({
    path: steps("flush-one"),
    note: `一番末尾のブロック ${dirty} のページ ${blockOf(trace.pool, dirty).page} を、ページを要求したスレッドが自分で書き出す。その前に、ページクリーナーも起こす`,
    rules: [{ rule: "wake-cleaner" }],
    focus: { blocks: [dirty] },
  });
  flushSinglePage(trace, dirty);
  trace.pool = takeFree(trace.pool);
  return dirty;
}

/** Puts a block into the page table and the LRU list for the page, and then reads the page from the data file into it. */
function read(trace: Trace, page: number): number {
  const id = takeBlock(trace);
  const isShort = trace.pool.lru.length < OLD_MIN_LENGTH;
  const moved = readMovesMidpoint(trace.pool) ? MIDPOINT_MOVED : "";
  trace.pool = setBlock(insertRead(trace.pool, page), id, { io: "read", latch: "X" });
  trace.show({
    path: steps("insert-midpoint"),
    note: isShort
      ? `LRU リストが ${OLD_MIN_LENGTH} 個に達するまでは境目が無いので、先頭に足す。読み終えるまで、I/O の状態は「読み込み中」で、スレッドはブロックの X ラッチを持つ`
      : `Old Sublist の先頭のブロックの直後に入れる。${moved}全件走査で 1 度だけ読むページが、New Sublist のページを追い出さないようにするため。読み終えるまで、I/O の状態は「読み込み中」で、スレッドはブロックの X ラッチを持つ`,
    rules: [
      isShort
        ? { rule: "no-midpoint-while-short" }
        : { rule: "lru-insert-position", part: "rows.ディスクから読み込むページ" },
      { rule: "page-table-entries", part: "rows.ページを読み込む前" },
      { rule: "read-latch" },
    ],
    focus: { wanted: page, blocks: [id], parts: ["table"] },
  });
  trace.pool = setBlock(trace.pool, id, { io: "none", latch: undefined, newestLsn: trace.pool.disk[page] });
  trace.show({
    path: steps("read"),
    note: `ブロック ${id} に、データファイルのページ ${page} を読み込む。読み終えたので、X ラッチを解放する`,
    rules: [{ rule: "read-latch" }],
    focus: { wanted: page, blocks: [id], pages: [page] },
  });
  return id;
}

/** Moves the block in the LRU list as an access to it does. */
function touch(trace: Trace, id: number): void {
  const { accessedAt, evictionsAtHead } = blockOf(trace.pool, id);
  const { clock, evictions } = trace.pool;
  if (accessedAt === undefined) trace.pool = setBlock(trace.pool, id, { accessedAt: clock });
  const focus = { blocks: [id] };
  if (evictions === 0) {
    trace.show({
      path: steps("is-evicted:no"),
      note: "追い出しがまだ 1 度も起きていないので、ブロックを LRU リストの中で動かさない",
      rules: isOld(trace.pool, id) ? [{ rule: "promote-old", part: "rows.1" }] : undefined,
      focus,
    });
    return;
  }
  if (!isOld(trace.pool, id)) {
    trace.show({ path: steps("is-evicted:yes", "is-old:no"), note: "Old Sublist のブロックではない", focus });
    const since = evictions - evictionsAtHead;
    if (since < MOVE_AFTER || trace.pool.lru[0] === id) return;
    trace.pool = moveToHead(trace.pool, id);
    trace.show({
      text: "New Sublist のブロックを先頭へ動かす",
      note: `このブロックを前に先頭へ動かしてから、${since} 回の追い出しが起きている`,
      rules: [{ rule: "move-new", part: "rows.1" }, { rule: "evictions-since-move" }],
      focus,
    });
    return;
  }
  const waited = accessedAt === undefined ? 0 : clock - accessedAt;
  if (waited < OLD_SECONDS) {
    trace.show({
      path: steps("is-evicted:yes", "is-old:no"),
      note:
        accessedAt === undefined
          ? "今が最初のアクセスなので、時刻を記録するだけで昇格させない"
          : `最初のアクセスから ${waited} 秒しかたっていないので、昇格させない。走査による続けての読み取りを、昇格から除くためである`,
      rules: [{ rule: "promote-old", part: "rows.3" }],
      focus,
    });
    return;
  }
  trace.show({
    path: steps("is-evicted:yes", "is-old:yes"),
    note: `最初のアクセス (${accessedAt} 秒) から ${waited} 秒たっている`,
    rules: [{ rule: "promote-old", part: "rows.2" }],
    focus,
  });
  trace.pool = moveToHead(trace.pool, id);
  trace.show({
    path: steps("promote"),
    note: "LRU リストの長さは変わらないので、New Sublist の末尾のブロックが Old Sublist に入る",
    focus,
  });
}

/** Looks the page up in the page table for a thread that asks for it, and gives its block if the pool has the page. */
export function lookUp(trace: Trace, page: number): number | undefined {
  trace.show({ path: steps("request"), note: `B+Tree がページ ${page} を要求する`, focus: { wanted: page } });
  const found = trace.pool.table[page];
  if (found === undefined) {
    trace.show({
      path: steps("in-table:no"),
      note: `ページ ${page} はバッファプールに無いので、ディスクから読み込む。まず、読み込む先のブロックを取る`,
      focus: { wanted: page, parts: ["table"] },
    });
  } else {
    trace.show({
      path: steps("in-table:yes"),
      note: `ページ ${page} はブロック ${found} に入っているので、ディスクは読まない`,
      focus: { wanted: page, blocks: [found], parts: ["table"] },
    });
  }
  return found;
}

/** Moves the block as an access of the thread that has it does, judges the read-ahead at the first access, and returns the page. */
export function access(trace: Trace, id: number, page: number): void {
  const isFirstAccess = blockOf(trace.pool, id).accessedAt === undefined;
  touch(trace, id);
  if (isFirstAccess) readAhead(trace, id);
  trace.show({ path: steps("return"), focus: { wanted: page, blocks: [id] } });
}

/** Gives the block of the page to a thread that reads it ("S") or changes it ("X"). */
export function request(trace: Trace, page: number, mode: "S" | "X"): number {
  const id = lookUp(trace, page) ?? read(trace, page);
  trace.pool = setBlock(trace.pool, id, { pins: blockOf(trace.pool, id).pins + 1, latch: mode });
  trace.show({
    path: [...steps("pin-latch"), ...(mode === "X" ? visits("modify-page", "latch") : [])],
    text: mode === "X" ? "ブロックの Pin を増やし、X ラッチを取得する" : "ブロックの Pin を増やし、S ラッチを取得する",
    note: "Pin が 1 以上の間、このブロックは追い出されない",
    rules: [
      { rule: "pin" },
      { rule: "latch-mode", part: mode === "X" ? "rows.ページを変えるスレッド" : "rows.ページを読むスレッド" },
      { rule: "evictable", part: "rows.1" },
    ],
    focus: { wanted: page, blocks: [id] },
  });
  access(trace, id, page);
  return id;
}

/** Gives the block back at the end of the mini-transaction. */
export function release(trace: Trace, id: number, result: string): void {
  const { pins, latch } = blockOf(trace.pool, id);
  const isChanged = latch === "X";
  trace.pool = setBlock(trace.pool, id, { pins: pins - 1, latch: undefined });
  trace.show({
    text: "使い終えて、ラッチを解放し、Pin を減らす",
    note: isChanged
      ? "mini-transaction が変えたページのラッチは、mini-transaction の終わりに解放する"
      : "mini-transaction が変えていないページのラッチは、mini-transaction の途中でも解放できる。このシミュレーションは、ページを読み終えた時点で解放する",
    rules: [{ rule: "pin" }, { rule: "latch-release", part: isChanged ? "rows.1" : "rows.2" }],
    focus: { blocks: [id] },
    result,
  });
}
