import { describe, expect, it } from "vite-plus/test";
import { PAGES } from "../buffer-operate/scale";
import type { Box } from "../../map/view";
import { CLEANER_BOX, LIST_BOXES, pool } from "./levels";
import { arrows, cells, chips, flushLinks, tableLinks, tiles } from "./pool-figure";

const isInside = (inner: Box, outer: Box): boolean =>
  inner.x >= outer.x &&
  inner.y >= outer.y &&
  inner.x + inner.width <= outer.x + outer.width &&
  inner.y + inner.height <= outer.y + outer.height;

const boxOf = (id: number): Box => {
  const tile = tiles.find((one) => one.id === id);
  if (tile === undefined) throw new Error(`no tile: ${id}`);
  return tile.box;
};

describe("cells", () => {
  it("has every page in the box of the page table", () => {
    // THEN
    expect(cells.map(({ page }) => page)).toEqual(Array.from({ length: PAGES }, (_, at) => at + 1));
    expect(cells.filter(({ box }) => !isInside(box, LIST_BOXES.table))).toEqual([]);
  });
});

describe("tiles", () => {
  it("has every block once: those of the LRU list and then those of the free list, in their orders", () => {
    // THEN
    expect(tiles.map(({ id }) => id)).toEqual([...pool.lru, ...pool.free]);
    expect(tiles).toHaveLength(pool.blocks.length);
  });

  it.each(["lru", "free"] as const)(
    "keeps the blocks of the %s list in its box, from left to right and then in a row below",
    (list) => {
      // WHEN
      const boxes = pool[list].map(boxOf);

      // THEN
      expect(boxes.filter((box) => !isInside(box, LIST_BOXES[list]))).toEqual([]);
      boxes.slice(1).forEach((box, at) => {
        const before = boxes[at];
        const isRight = box.y === before.y && box.x >= before.x + before.width;
        expect(isRight || box.y >= before.y + before.height).toBe(true);
      });
    },
  );

  it("has the blocks of the LRU list in one row", () => {
    // WHEN
    const tops = pool.lru.map((id) => boxOf(id).y);

    // THEN
    expect(new Set(tops).size).toBe(1);
  });
});

describe("chips", () => {
  it("has the entries of the flush list in its order, in its box", () => {
    // THEN
    expect(chips.map(({ id }) => id)).toEqual(pool.flush);
    expect(chips.filter(({ box }) => !isInside(box, LIST_BOXES.flush))).toEqual([]);
  });
});

describe("tableLinks", () => {
  it("goes from each page of the pool down to the top of the block that holds it", () => {
    // GIVEN
    const pages = Object.keys(pool.table).map(Number);

    // THEN
    expect(tableLinks).toHaveLength(pages.length);
    pages.forEach((page, at) => {
      const cell = cells[page - 1].box;
      const tile = boxOf(pool.table[page]);
      expect(tableLinks[at].from).toEqual({ x: cell.x + cell.width / 2, y: cell.y + cell.height });
      expect(tableLinks[at].to).toEqual({ x: tile.x + tile.width / 2, y: tile.y });
    });
  });
});

describe("flushLinks", () => {
  it("goes from each entry of the flush list up to the bottom of the same block in the LRU list", () => {
    // THEN
    expect(flushLinks).toHaveLength(pool.flush.length);
    pool.flush.forEach((id, at) => {
      const tile = boxOf(id);
      const { from, to } = flushLinks[at];
      expect(from.y).toBe(chips[at].box.y);
      expect(to.y).toBe(tile.y + tile.height);
      expect(to.x).toBeGreaterThan(tile.x);
      expect(to.x).toBeLessThan(tile.x + tile.width);
    });
  });
});

describe("arrows", () => {
  it("says what moves a block between the two lists, and what the page cleaner does to the tails", () => {
    // WHEN
    const texts = arrows.map(({ text }) => text);

    // THEN
    expect(texts).toEqual(["読み込む", "追い出す", "空きブロックを作る", "末尾からディスクへ書き出す"]);
  });

  it("has the texts of the two moves in the room between the two lists", () => {
    // GIVEN
    const { lru, free } = LIST_BOXES;

    // WHEN
    const moves = arrows.slice(0, 2);

    // THEN
    for (const { x, y } of moves) {
      expect(x).toBeGreaterThan(lru.x + lru.width);
      expect(x).toBeLessThan(free.x);
      expect(y).toBeGreaterThan(lru.y);
      expect(y).toBeLessThan(lru.y + lru.height);
    }
  });

  it("has the text of what the page cleaner does to the LRU list between the rows of the boxes", () => {
    // WHEN
    const [, , emptied] = arrows;

    // THEN
    expect(emptied.y).toBeGreaterThan(LIST_BOXES.lru.y + LIST_BOXES.lru.height);
    expect(emptied.y).toBeLessThan(CLEANER_BOX.y);
  });
});
