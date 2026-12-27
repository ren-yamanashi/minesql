import { describe, expect, it } from "vite-plus/test";
import { classModel, graphOf } from "./graph";
import { place, type PlacedBox, wrap } from "./layout";

const placed = await place(graphOf(classModel));
const boxOf = (id: string): PlacedBox => {
  const found = placed.boxes.find(({ box }) => box.id === id);
  if (found === undefined) throw new Error(`no box: ${id}`);
  return found;
};
const isIn = (inner: PlacedBox, outer: PlacedBox): boolean =>
  inner.x >= outer.x &&
  inner.y >= outer.y &&
  inner.x + inner.width <= outer.x + outer.width &&
  inner.y + inner.height <= outer.y + outer.height;
const isApart = (a: PlacedBox, b: PlacedBox): boolean =>
  a.x + a.width <= b.x || b.x + b.width <= a.x || a.y + a.height <= b.y || b.y + b.height <= a.y;

describe("place", () => {
  it("puts the boxes of a frame in it, and no box on another", () => {
    // GIVEN
    const boxes = placed.boxes.filter(({ box }) => box.look !== "frame");

    // WHEN
    const outside = boxes.filter(({ box, ...rect }) => box.frame && !isIn({ box, ...rect }, boxOf(box.frame)));
    const overlaps = boxes.flatMap((a, at) => boxes.slice(at + 1).filter((b) => !isApart(a, b)));

    // THEN
    expect(outside).toEqual([]);
    expect(overlaps).toEqual([]);
  });

  it("draws every line from the edge of its first box to the edge of its last", () => {
    // GIVEN
    const isOnEdge = ({ x, y, width, height }: PlacedBox, point: { x: number; y: number }) => {
      const near = (a: number, b: number) => Math.abs(a - b) < 1;
      const isBeside = point.x > x - 1 && point.x < x + width + 1 && point.y > y - 1 && point.y < y + height + 1;
      return (
        isBeside &&
        [near(point.x, x), near(point.x, x + width), near(point.y, y), near(point.y, y + height)].includes(true)
      );
    };

    // WHEN
    const loose = placed.lines.filter(
      ({ line, points }) =>
        points.length < 2 ||
        !isOnEdge(boxOf(line.from), points[0]) ||
        !isOnEdge(boxOf(line.to), points[points.length - 1]),
    );

    // THEN
    expect(loose).toEqual([]);
  });

  it("puts a whole above its parts, and an element above its kinds", () => {
    // GIVEN
    const lines = placed.lines.map(({ line }) => line);

    // WHEN
    const upsideDown = lines.filter(({ kind, from, to }) => {
      if (kind !== "composes" && kind !== "inherits") return false;
      const [above, below] = kind === "composes" ? [from, to] : [to, from];
      return boxOf(above).y >= boxOf(below).y;
    });

    // THEN
    expect(upsideDown).toEqual([]);
  });
});

describe("wrap", () => {
  it.each([
    ["あいうえお", 30, ["あいう", "えお"]],
    ["あいう、え", 30, ["あいう、", "え"]],
    ["あい (うえ", 30, ["あい", "(うえ"]],
    ["あ", 30, ["あ"]],
  ])("breaks %s at a width of %d", (text, width, expected) => {
    // WHEN
    const lines = wrap(text, width, 10);

    // THEN
    expect(lines).toEqual(expected);
  });
});
