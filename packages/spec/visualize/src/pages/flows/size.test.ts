import { describe, expect, it } from "vite-plus/test";
import type { Box } from "./graph";
import { lineCount, opensPhase, sizeOf } from "./size";

const box = (texts: { text: string; phase?: string }[]): Box => ({
  id: "a",
  kind: "actions",
  lines: texts.map((line, index) => ({ step: `${index}`, number: index + 1, moves: [], ...line })),
  isStart: false,
  isEnd: false,
});

describe("lineCount", () => {
  it("counts a text that just fits as one line and a longer one as two", () => {
    // GIVEN a width of 10 full-width characters
    const width = 140;

    // WHEN
    const fitting = lineCount("あ".repeat(10), width);
    const longer = lineCount("あ".repeat(11), width);

    // THEN
    expect(fitting).toBe(1);
    expect(longer).toBe(2);
  });
});

describe("opensPhase", () => {
  it("is true only for the first of the steps of a phase", () => {
    // GIVEN
    const input = box([{ text: "A" }, { text: "B", phase: "p" }, { text: "C", phase: "p" }]);

    // WHEN
    const opened = input.lines.map((_, index) => opensPhase(input, index));

    // THEN
    expect(opened).toEqual([false, true, false]);
  });
});

describe("sizeOf", () => {
  it("makes a box higher for each line it holds", () => {
    // GIVEN
    const one = box([{ text: "A" }]);
    const two = box([{ text: "A" }, { text: "B" }]);

    // WHEN
    const heights = [one, two].map((input) => sizeOf(input, "hexagon").height);

    // THEN
    expect(heights[1] - heights[0]).toBe(30);
  });
});
