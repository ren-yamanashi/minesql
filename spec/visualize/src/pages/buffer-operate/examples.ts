import { type Pool, startPool } from "./pool";
import { OLD_MIN_LENGTH } from "./scale";
import { after, type Operation } from "./simulate/run";

export type Example = { title: string; pool: Pool; operation: Operation };

const reads = (...pages: number[]): Operation[] => pages.map((page) => ({ kind: "read", page }));
const modifies = (...pages: number[]): Operation[] => pages.map((page) => ({ kind: "modify", page }));

/** The pool the page opens with: the three lists have blocks, the LRU list has its midpoint, and four pages are read ahead. */
export const startingPool = after(startPool(), [...reads(1, 2, 3, 4), ...modifies(3)]);

/** An order to read pages in without a read-ahead: the last page of a unit comes before the others of the unit. */
const APART = [4, 1, 2, 3, 8, 5, 6, 7, 12, 9, 10, 11, 16, 13];

/** Every block has a page, and no page is dirty. */
const full = after(startPool(), reads(...APART));
const tailOf = (pool: Pool, count: number): number[] =>
  pool.lru.slice(-count).map((id) => pool.blocks.find((block) => block.id === id)?.page as number);
/** The full pool whose page cleaner has decided a target once, so that its next target comes from the dirty pages. */
const settled = after(startPool(), [...reads(APART[0]), { kind: "clean" }, ...reads(...APART.slice(1))]);

const evicted = after(full, reads(14));
/** Pages of the New Sublist of the full pool. */
const MANY = [1, 2, 3, 5, 6, 7, 8, 9];

/** Pools with an operation that shows what the operations on the pool at hand seldom reach. */
export const examples: readonly Example[] = [
  { title: "起動直後にページ 1 を読む", pool: startPool(), operation: { kind: "read", page: 1 } },
  {
    title: "境目のある LRU リストにページ 7 を読み込む",
    pool: after(startPool(), reads(...APART.slice(0, OLD_MIN_LENGTH))),
    operation: { kind: "read", page: 7 },
  },
  {
    title: "ページ 1、2、3 に続けてページ 4 を読む (線形先読み)",
    pool: after(startPool(), reads(1, 2, 3)),
    operation: { kind: "read", page: 4 },
  },
  {
    title: "ページ 8、7、6 に続けてページ 5 を読む (降順の線形先読み)",
    pool: after(startPool(), reads(8, 7, 6)),
    operation: { kind: "read", page: 5 },
  },
  { title: "バッファプールにあるページ 4 を変更する", pool: full, operation: { kind: "modify", page: 4 } },
  { title: "空きブロックが無いときにページ 14 を読む", pool: full, operation: { kind: "read", page: 14 } },
  {
    title: "LRU リストの末尾がどれもダーティーなときにページ 14 を読む",
    pool: after(full, modifies(...tailOf(full, 3))),
    operation: { kind: "read", page: 14 },
  },
  {
    title: "別のスレッドと同時に、ページ 9 を読む",
    pool: startingPool,
    operation: { kind: "read", page: 9, other: "registers" },
  },
  { title: "Old Sublist のページ 14 を、続けてもう 1 度読む", pool: evicted, operation: { kind: "read", page: 14 } },
  {
    title: "Old Sublist のページ 14 を 1 秒後にもう 1 度読む",
    pool: after(evicted, [{ kind: "wait" }]),
    operation: { kind: "read", page: 14 },
  },
  {
    title: "ページクリーナーが 1 周する",
    // Dirty pages in both sublists: one within the depth from the tail, the others for the flush list
    pool: after(settled, modifies(1, 2, 3, tailOf(settled, 2)[0])),
    operation: { kind: "clean" },
  },
  {
    title: "ページクリーナーが LRU リストの末尾から書き出す間に、別のスレッドがそのページを読む",
    // A dirty page within the depth from the tail, which the round writes from the LRU list
    pool: after(settled, modifies(1, 2, 3, tailOf(settled, 2)[0])),
    operation: { kind: "clean", other: "reads" },
  },
  {
    title: "ダーティーページが多いときに、ページクリーナーが 1 周する",
    // Enough dirty pages for a target over the pages a batch holds
    pool: after(settled, modifies(...MANY)),
    operation: { kind: "clean" },
  },
  {
    title: "起動後、最初に目標のページ数を決める周で、ページクリーナーが 1 周する",
    pool: after(full, modifies(...MANY)),
    operation: { kind: "clean" },
  },
  {
    title: "ページの変更が無く、読み込みだけがあった後に、ページクリーナーが 1 周する",
    // The round before leaves dirty pages, and the read after it does not move the LSN
    pool: after(settled, [...modifies(...MANY), { kind: "clean" }, ...reads(1)]),
    operation: { kind: "clean" },
  },
  {
    title: "サーバーに処理がないときに、ページクリーナーが 1 周する",
    // The round before leaves dirty pages, and no request comes after it
    pool: after(settled, [...modifies(...MANY), { kind: "clean" }]),
    operation: { kind: "clean" },
  },
  {
    title: "空きブロックを待つスレッドに起こされて、ページクリーナーが 1 周する",
    // The read finds the tail dirty, writes a page by itself, and wakes the page cleaner
    pool: after(full, [...modifies(...tailOf(full, 3), 1), { kind: "read", page: 14 }]),
    operation: { kind: "wake" },
  },
  {
    title: "ページを 8 つ読んだ後に、終了して起動する",
    pool: after(startPool(), reads(...APART.slice(0, 8))),
    operation: { kind: "restart" },
  },
  {
    title: "ページを 1 つだけ読んだ後に、終了して起動する",
    pool: after(startPool(), reads(2)),
    operation: { kind: "restart" },
  },
];
