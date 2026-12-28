import { describe, expect, it } from "vite-plus/test";
import { examples } from "./examples";
import { BLOCK, HEIGHT, placeBlocks, placeFlush, sublistsOf, WIDTH } from "./place";
import { run } from "./simulate/run";

const pools = examples.flatMap(({ pool, operation }) => [pool, ...run(pool, operation).map((frame) => frame.pool)]);

describe("placeBlocks", () => {
  it("stands every block inside the picture, and no two on each other", () => {
    for (const pool of pools) {
      // WHEN
      const places = [...placeBlocks(pool).values()];

      // THEN
      expect(places).toHaveLength(pool.blocks.length);
      for (const { x, y } of places) {
        expect(x).toBeGreaterThanOrEqual(0);
        expect(x + BLOCK.width).toBeLessThanOrEqual(WIDTH);
        expect(y + BLOCK.height).toBeLessThanOrEqual(HEIGHT);
        expect(places.filter((other) => other.y === y && Math.abs(other.x - x) < BLOCK.width)).toHaveLength(1);
      }
    }
  });
});

describe("placeFlush", () => {
  it("stands an entry for each block of the flush list, in the order of the list", () => {
    for (const pool of pools) {
      // WHEN
      const places = placeFlush(pool);

      // THEN
      const xs = pool.flush.map((id) => places.get(id)?.x as number);
      expect(xs).toEqual(xs.toSorted((a, b) => a - b));
      expect(places.size).toBe(pool.flush.length);
    }
  });
});

describe("sublistsOf", () => {
  it("splits the blocks of the LRU list between the two sublists without a gap", () => {
    for (const pool of pools) {
      // WHEN
      const sublists = sublistsOf(pool);

      // THEN
      if (sublists === undefined) continue;
      expect(sublists.new.to).toBe(sublists.old.from);
      expect(sublists.new.from).toBeLessThan(sublists.new.to);
      expect(sublists.old.from).toBeLessThan(sublists.old.to);
    }
  });
});
