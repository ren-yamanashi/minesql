import { describe, expect, it } from "vite-plus/test";
import { box, choice, type Laid, loop, optional, sequence, sizes, stack, type SyntaxShapes } from "./syntax-parts.ts";

const { turn: r, gap, boxHeight, boxPadding } = sizes;
const word = (width: number) => box("word", "x", width - 2 * boxPadding);
const drawn = (part: Laid, x = 0, y = 100): SyntaxShapes => {
  const out: SyntaxShapes = { paths: [], boxes: [], arrows: [] };
  part.draw(x, y, out);
  return out;
};

describe("box", () => {
  it("is as wide as its text and padding, or its caption, and takes the room of the caption above it", () => {
    // GIVEN
    const plain = box("rule", "expr", 40);
    const captioned = box("rule", "ident", 40, ["スキーマ名", 60]);

    // WHEN
    const shapes = drawn(captioned, 5, 50);

    // THEN
    expect([plain.width, plain.up, plain.down, plain.height]).toEqual([60, boxHeight / 2, boxHeight / 2, 0]);
    expect([captioned.width, captioned.up]).toEqual([80, boxHeight / 2 + sizes.caption]);
    expect(shapes.boxes).toEqual([
      { x: 5, y: 50 - boxHeight / 2, width: 80, kind: "rule", text: "ident", caption: "スキーマ名" },
    ]);
  });
});

describe("sequence", () => {
  it("puts the parts one after another with a line of the gap between two of them", () => {
    // GIVEN
    const row = sequence([word(30), word(40)]);

    // WHEN
    const shapes = drawn(row);

    // THEN
    expect(row.width).toBe(30 + gap + 40);
    expect(shapes.boxes.map((found) => found.x)).toEqual([0, 30 + gap]);
    expect(shapes.paths).toEqual([`M30 100h${gap}`]);
  });
});

describe("choice", () => {
  it("puts the first option on the line and the others below, with room for the turns on both sides", () => {
    // GIVEN
    const options = choice([word(30), word(50)]);

    // WHEN
    const shapes = drawn(options);

    // THEN
    expect(options.width).toBe(50 + 4 * r);
    expect(options.height).toBe(0);
    expect(options.down).toBe(boxHeight / 2 + sizes.apart + boxHeight);
    const [first, second] = shapes.boxes;
    expect(first?.y).toBe(100 - boxHeight / 2);
    expect(second?.y).toBe(100 + boxHeight / 2 + sizes.apart);
    expect(shapes.boxes.every((found) => found.x === 2 * r)).toBe(true);
  });
});

describe("optional", () => {
  it("draws a line above the part from its entry to its exit", () => {
    // GIVEN
    const part = optional(word(30));

    // WHEN
    const shapes = drawn(part);

    // THEN
    expect(part.width).toBe(30 + 4 * r);
    expect(part.up).toBe(boxHeight / 2 + sizes.apart);
    const around = shapes.paths.find((path) => path.startsWith("M0 100a"));
    expect(around).toContain(`V${100 - part.up + r}`);
    expect(around).toMatch(new RegExp(`a${r} ${r} 0 0 0 ${r} ${r}$`));
  });
});

describe("loop", () => {
  it("goes back below the part through the separator, with an arrow between the separator and the turn", () => {
    // GIVEN
    const part = loop(word(60), word(20));

    // WHEN
    const shapes = drawn(part);

    // THEN
    expect(part.width).toBe(60 + 2 * r);
    const [item, separator] = shapes.boxes;
    expect(item?.x).toBe(r);
    expect(separator?.x).toBe(r + (60 - 20) / 2);
    const [arrow] = shapes.arrows;
    expect(arrow?.y).toBe((separator?.y ?? 0) + boxHeight / 2);
    expect(arrow?.x).toBeGreaterThan((separator?.x ?? 0) + 20);
    expect(arrow?.x).toBeLessThan(r + 60);
  });

  it("widens to leave room for the arrow beside a separator as wide as the part", () => {
    // GIVEN
    const part = loop(word(20), word(20));

    // WHEN
    const width = part.width;

    // THEN
    expect(width).toBe(20 + 2 * sizes.arrow + 2 * r);
  });
});

describe("stack", () => {
  it("puts each row below the one before it and leaves from the end of the last row", () => {
    // GIVEN
    const rows = stack([sequence([word(30), word(30)]), sequence([word(40)])]);

    // WHEN
    const shapes = drawn(rows);

    // THEN
    expect(rows.width).toBe(30 + gap + 30 + 2 * r);
    expect(rows.height).toBeGreaterThan(boxHeight);
    const [, , last] = shapes.boxes;
    expect(last?.x).toBe(r);
    expect((last?.y ?? 0) + boxHeight / 2).toBe(100 + rows.height);
    expect(shapes.paths.at(-1)).toBe(`M${r + 40} ${100 + rows.height}H${rows.width}`);
  });
});
