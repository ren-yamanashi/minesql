import { describe, expect, it } from "vite-plus/test";
import { boxHeight, countLines, toSlots } from "./box-size";
import type { Box } from "./diagram";

describe("countLines", () => {
  it("gives a text that is too wide for one line two lines", () => {
    // GIVEN
    const text = "あ".repeat(11);

    // WHEN
    const lines = countLines(text, 110, 10);

    // THEN
    expect(lines).toBe(2);
  });

  it("gives an empty text one line", () => {
    // GIVEN
    const text = "";

    // WHEN
    const lines = countLines(text, 110, 10);

    // THEN
    expect(lines).toBe(1);
  });
});

describe("boxHeight", () => {
  it("gives a box one more line for the relation that puts it in its frame", () => {
    // GIVEN
    const box: Box = {
      id: "a",
      elementId: "a",
      role: "element",
      name: "レコード",
      kinds: [],
      attributes: [],
      parent: "b",
    };

    // WHEN
    const heights = [boxHeight(box, "summary"), boxHeight({ ...box, held: "ノードが持つ (関係)" }, "summary")];

    // THEN
    expect(heights[1] - heights[0]).toBe(19);
  });
});

describe("toSlots", () => {
  it("keeps each height once when they are within the limit", () => {
    // GIVEN
    const heights = [80, 40, 80];

    // WHEN
    const slots = toSlots(heights, 2);

    // THEN
    expect(slots).toEqual([40, 80]);
  });

  it("drops the smaller of the two closest heights when there are too many, so that each box still fits", () => {
    // GIVEN
    const heights = [40, 50, 100];

    // WHEN
    const slots = toSlots(heights, 2);

    // THEN
    expect(slots).toEqual([50, 100]);
  });
});
