import { visits } from "../../operate/simulate/trace";
import { giveBack, insertByOther, type Pool, setBlock } from "../pool";
import { access, lookUp, takeBlock } from "./request";
import type { Trace } from "./trace";

const steps = (...names: string[]) => visits("request-page", ...names);

/** Whether another thread can register the page while a thread that asked for it takes a block: each takes a free one. */
export const canRegisterMeanwhile = (pool: Pool, page: number): boolean =>
  pool.table[page] === undefined && pool.free.length >= 2;

/** Gives the block of the page to a thread that reads it, when another thread registers the page while the thread takes a block. */
export function requestBehind(trace: Trace, page: number): number {
  if (!canRegisterMeanwhile(trace.pool, page)) throw new Error(`no other thread can register the page ${page}`);
  lookUp(trace, page);
  const mine = takeBlock(trace);
  const [theirs] = trace.pool.free;
  const focus = { wanted: page, blocks: [theirs] };
  trace.pool = setBlock(insertByOther(trace.pool, page), theirs, { io: "read", latch: "X" });
  trace.show({
    path: steps("insert-midpoint"),
    text: `別のスレッドが、ページ ${page} をブロック ${theirs} に登録し、読み込み始める`,
    note: `このスレッドが空きブロックを取る間に、同じページを要求した別のスレッドが、先にページテーブルに登録した。読み終えるまで、別のスレッドはブロック ${theirs} の X ラッチを持つ`,
    rules: [{ rule: "read-latch" }, { rule: "page-table-entries", part: "rows.ページを読み込む前" }],
    isByOther: true,
    focus: { ...focus, parts: ["table"] },
  });
  trace.show({
    text: "ページテーブルを引き直す",
    note: `ページ ${page} は、ブロック ${theirs} に登録済みになっている。空きブロックを取ったスレッドは、ページテーブルに登録する前に、ページテーブルを引き直す`,
    rules: [{ rule: "lookup-before-register" }, { rule: "registered-meanwhile" }],
    focus: { ...focus, parts: ["table"] },
  });
  trace.pool = giveBack(trace.pool);
  trace.show({
    text: `取ったブロック ${mine} をフリーリストへ戻す`,
    note: `ページ ${page} には、登録済みのブロック ${theirs} を使う`,
    rules: [{ rule: "registered-meanwhile" }],
    focus: { wanted: page, blocks: [mine], parts: ["free"] },
  });
  trace.pool = setBlock(trace.pool, theirs, { pins: 1 });
  trace.show({
    text: `ブロック ${theirs} の Pin を増やし、ラッチを取れるまで待つ`,
    note: `ブロック ${theirs} は読み込み中で、別のスレッドが X ラッチを持っている。Pin が 1 以上の間、このブロックは追い出されない`,
    rules: [{ rule: "wait-for-read" }, { rule: "pin" }, { rule: "evictable", part: "rows.1" }],
    focus,
  });
  trace.pool = setBlock(trace.pool, theirs, { io: "none", latch: undefined, newestLsn: trace.pool.disk[page] });
  trace.show({
    path: steps("read"),
    text: `別のスレッドが、ページ ${page} を読み終えて、X ラッチを解放する`,
    note: `ブロック ${theirs} に、データファイルのページ ${page} が入った。I/O の状態は「なし」に戻る`,
    rules: [{ rule: "read-latch" }],
    isByOther: true,
    focus: { ...focus, pages: [page] },
  });
  trace.pool = setBlock(trace.pool, theirs, { latch: "S" });
  trace.show({
    path: steps("pin-latch"),
    text: "待っていたスレッドが、S ラッチを取る",
    note: "X ラッチが解放されたので、ラッチを取れる。Pin は、待つ前に増やしてある",
    rules: [{ rule: "wait-for-read" }, { rule: "latch-mode", part: "rows.ページを読むスレッド" }],
    focus,
  });
  access(trace, theirs, page);
  trace.pool = setBlock(trace.pool, theirs, { pins: 2 });
  trace.show({
    text: `別のスレッドも、ブロック ${theirs} の Pin を増やし、S ラッチを取る`,
    note: "別のスレッドも、同じページを読む。Pin は、2 つのスレッドの分で 2 になる",
    rules: [{ rule: "pin" }, { rule: "latch-mode", part: "rows.ページを読むスレッド" }],
    isByOther: true,
    focus,
  });
  trace.pool = setBlock(trace.pool, theirs, { pins: 1 });
  trace.show({
    text: "別のスレッドが使い終えて、S ラッチを解放し Pin を減らす",
    note: "このスレッドの S ラッチと Pin は残る",
    rules: [{ rule: "pin" }],
    isByOther: true,
    focus,
  });
  return theirs;
}
