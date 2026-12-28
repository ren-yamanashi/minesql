import { type Pool, startPool } from "./pool";
import { BLOCKS, OLD_MIN_LENGTH } from "./scale";
import { after, type Operation } from "./simulate/run";

export type Example = { title: string; pool: Pool; operation: Operation };

const reads = (...pages: number[]): Operation[] => pages.map((page) => ({ kind: "read", page }));
const modifies = (...pages: number[]): Operation[] => pages.map((page) => ({ kind: "modify", page }));
const upTo = (count: number): number[] => Array.from({ length: count }, (_, at) => at + 1);

/** The pool the page opens with: the three lists have blocks, and the LRU list has its midpoint. */
export const startingPool = after(startPool(), [...reads(...upTo(8)), ...modifies(3)]);

/** Every block has a page, and no page is dirty. */
const full = after(startPool(), reads(...upTo(BLOCKS)));
const tailOf = (pool: Pool, count: number): number[] =>
  pool.lru.slice(-count).map((id) => pool.blocks.find((block) => block.id === id)?.page as number);

const evicted = after(full, reads(11));

/** Pools with an operation that shows what the operations on the pool at hand seldom reach. */
export const examples: readonly Example[] = [
  { title: "起動直後にページ 1 を読む", pool: startPool(), operation: { kind: "read", page: 1 } },
  {
    title: "境目のある LRU リストにページ 7 を読み込む",
    pool: after(startPool(), reads(...upTo(OLD_MIN_LENGTH))),
    operation: { kind: "read", page: 7 },
  },
  { title: "バッファプールにあるページ 4 を変更する", pool: full, operation: { kind: "modify", page: 4 } },
  { title: "空きブロックが無いときにページ 11 を読む", pool: full, operation: { kind: "read", page: 11 } },
  {
    title: "LRU リストの末尾がどれもダーティーなときにページ 11 を読む",
    pool: after(full, modifies(...tailOf(full, 3))),
    operation: { kind: "read", page: 11 },
  },
  {
    title: "Old Sublist のページ 11 を 1 秒後にもう 1 度読む",
    pool: after(evicted, [{ kind: "wait" }]),
    operation: { kind: "read", page: 11 },
  },
  {
    title: "ページクリーナーが 1 周する",
    // Dirty pages in both sublists: one within the depth from the tail, the others for the flush list
    pool: after(full, modifies(4, 5, 6, tailOf(full, 2)[0])),
    operation: { kind: "clean" },
  },
];
