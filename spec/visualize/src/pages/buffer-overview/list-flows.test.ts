import { describe, expect, it } from "vite-plus/test";
import { WIDTH } from "../buffer-operate/place";
import { startPool } from "../buffer-operate/pool";
import { LISTS, pool, ROW_VIEWS } from "./levels";
import { flowsOf } from "./list-flows";

/** The width of a letter of the picture, at most. */
const LETTER = 10.5;

describe("flowsOf", () => {
  it.each(LISTS)(
    "has arrows around the %s whose texts stand in the part of the picture that its panel shows",
    (list) => {
      // GIVEN
      const { top, height } = ROW_VIEWS[list];

      // WHEN
      const flows = flowsOf(list, pool);

      // THEN
      expect(flows.length).toBeGreaterThan(1);
      for (const { x, y, anchor, lines } of flows) {
        const width = Math.max(...lines.map((line) => line.length)) * LETTER;
        const left = anchor === "start" ? x : x - width / 2;
        expect(left).toBeGreaterThanOrEqual(0);
        expect(left + width).toBeLessThanOrEqual(WIDTH);
        expect(y - LETTER).toBeGreaterThanOrEqual(top);
        expect(y + (lines.length - 1) * 13).toBeLessThanOrEqual(top + height);
      }
    },
  );

  it("names a page of the pool and one that is not in it, around the page table", () => {
    // WHEN
    const texts = flowsOf("table", pool).flatMap(({ lines }) => lines);

    // THEN
    expect(texts).toEqual([
      "ページ 1 を要求",
      "ある: ブロック 1 のページを返す",
      "ページ 9 を要求",
      "無い: データファイルから読み込む",
    ]);
  });

  it("has only what a pool of empty blocks does: taking a block from the free list and missing a page", () => {
    // GIVEN
    const empty = startPool();

    // WHEN
    const counts = LISTS.map((list) => flowsOf(list, empty).length);

    // THEN
    expect(counts).toEqual([2, 0, 2, 0]);
  });
});
