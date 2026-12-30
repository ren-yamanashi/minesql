import { describe, expect, it } from "vite-plus/test";
import { isFrameLike } from "./graph";
import { framesUnderLines, goesThrough, type Placed, type PlacedBox } from "./layout";
import { draw, layOut } from "./sheets";
import { graphAt } from "./whole";

const levels = layOut(await draw(graphAt, {})).map(({ id, placed }): [string, Placed] => [id ?? "the whole", placed]);
const boxIn = (placed: Placed, id: string | undefined): PlacedBox => {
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

describe.each(levels)("place: %s", (_, placed) => {
  it("puts the boxes of a frame in it, and no box on another", () => {
    // GIVEN
    const boxes = placed.boxes.filter(({ box }) => !isFrameLike(box));

    // WHEN
    const outside = placed.boxes.filter((one) => one.box.frame && !isIn(one, boxIn(placed, one.box.frame)));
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
        !isOnEdge(boxIn(placed, line.from), points[0]) ||
        !isOnEdge(boxIn(placed, line.to), points[points.length - 1]),
    );

    // THEN
    expect(loose).toEqual([]);
  });

  it("draws no line over the name of a frame, nor through a box that the line does not join", () => {
    // GIVEN
    const boxes = placed.boxes.filter(({ box }) => !isFrameLike(box));

    // WHEN
    const underLines = framesUnderLines(placed);
    const crossed = placed.lines.flatMap(({ line, points }) =>
      boxes
        .filter((one) => one.box.id !== line.from && one.box.id !== line.to && goesThrough(points, one))
        .map(({ box }) => [line.id, box.id]),
    );

    // THEN
    expect(underLines).toEqual([]);
    expect(crossed).toEqual([]);
  });

  it("puts a whole above its parts, and an element above its kinds", () => {
    // GIVEN
    const lines = placed.lines.map(({ line }) => line);

    // WHEN
    const upsideDown = lines.filter(({ kind, from, to }) => {
      if (kind !== "composes" && kind !== "inherits") return false;
      const [above, below] = kind === "composes" ? [from, to] : [to, from];
      return boxIn(placed, above).y >= boxIn(placed, below).y;
    });

    // THEN
    expect(upsideDown).toEqual([]);
  });
});
