import { describe, expect, it } from "vite-plus/test";
import { blockOf, startPool } from "../buffer-operate/pool";
import { COUNT, rowsOf, TILE } from "./count-figure";
import { pool } from "./levels";

describe("rowsOf", () => {
  it("shows every page of the pool once, under one index", () => {
    // GIVEN
    const inPool = pool.lru.map((id) => blockOf(pool, id).page);

    // WHEN
    const rows = rowsOf(pool);

    // THEN
    const shown = rows.flatMap(({ tiles }) => tiles.map(({ page }) => page));
    expect(shown.toSorted((a, b) => a - b)).toEqual(inPool.toSorted((a, b) => (a ?? 0) - (b ?? 0)));
  });

  it("counts the leaf pages of an index, and leaves out the page that is not a leaf page", () => {
    // WHEN
    const rows = rowsOf(pool);

    // THEN
    for (const { tiles, count } of rows) {
      expect(tiles.filter(({ isLeaf }) => !isLeaf)).toHaveLength(1);
      expect(count).toBe(tiles.length - 1);
    }
  });

  it("puts the blocks of an index side by side, left of its count", () => {
    // WHEN
    const rows = rowsOf(pool);

    // THEN
    for (const { tiles } of rows) {
      const lefts = tiles.map(({ box }) => box.x);
      expect(lefts).toEqual(lefts.toSorted((a, b) => a - b));
      expect(Math.min(...lefts.slice(1).map((left, at) => left - lefts[at]))).toBeGreaterThanOrEqual(TILE.width);
      expect(Math.max(...lefts) + TILE.width).toBeLessThan(COUNT.x);
    }
  });

  it("counts no page for a pool without a page", () => {
    // WHEN
    const rows = rowsOf(startPool());

    // THEN
    expect(rows.map(({ count }) => count)).toEqual([0, 0]);
  });
});
