import { describe, expect, it } from "vite-plus/test";
import { countLines, toSlots } from "./box-size";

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
