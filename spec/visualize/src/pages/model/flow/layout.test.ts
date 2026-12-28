import { describe, expect, it } from "vite-plus/test";
import { models } from "../../../model/model";
import { chartOf, type Flow } from "./chart";
import { LINE_HEIGHT, place, type Placed, type PlacedArrow, type PlacedNode, type Point } from "./layout";
import { widthOf } from "./lines";

const charts = await Promise.all(
  Object.entries(models).flatMap(([module, model]) =>
    Object.entries(model.flows as unknown as Record<string, Flow>).map(
      async ([id, flow]): Promise<[string, Placed]> => [`${module} ${id}`, await place(chartOf(flow))],
    ),
  ),
);
const nodeIn = (placed: Placed, id: string): PlacedNode => {
  const found = placed.nodes.find(({ node }) => node.id === id);
  if (found === undefined) throw new Error(`no step: ${id}`);
  return found;
};
const isApart = (a: PlacedNode, b: PlacedNode): boolean =>
  a.x + a.width <= b.x || b.x + b.width <= a.x || a.y + a.height <= b.y || b.y + b.height <= a.y;
/** How far the point is from the middle of the shape, where 1 is the outline of a diamond. */
const reachOf = ({ x, y, width, height }: PlacedNode, point: Point): number =>
  Math.abs(point.x - (x + width / 2)) / (width / 2) + Math.abs(point.y - (y + height / 2)) / (height / 2);
const isOnOutline = (placed: PlacedNode, point: Point): boolean => {
  if (placed.node.shape === "diamond") return Math.abs(reachOf(placed, point) - 1) < 0.01;
  const { x, y, width, height } = placed;
  const near = (a: number, b: number) => Math.abs(a - b) < 1;
  const isBeside = point.x > x - 1 && point.x < x + width + 1 && point.y > y - 1 && point.y < y + height + 1;
  return isBeside && (near(point.x, x) || near(point.x, x + width) || near(point.y, y) || near(point.y, y + height));
};
const partsOf = ({ points }: PlacedArrow): [Point, Point][] => points.slice(1).map((to, at) => [points[at], to]);
const isBetween = (value: number, a: number, b: number): boolean =>
  value > Math.min(a, b) + 0.5 && value < Math.max(a, b) - 0.5;
/** Whether an upright part of one arrow and a level part of another meet away from their ends. */
const crosses = ([a, b]: [Point, Point], [c, d]: [Point, Point]): boolean => {
  const isUpright = (from: Point, to: Point) => Math.abs(from.x - to.x) < 0.5;
  if (isUpright(a, b) === isUpright(c, d)) return false;
  const [upright, level] = isUpright(a, b) ? [a, c] : [c, a];
  const [levelEnd, uprightEnd] = isUpright(a, b) ? [d, b] : [b, d];
  return isBetween(upright.x, level.x, levelEnd.x) && isBetween(level.y, upright.y, uprightEnd.y);
};

describe.each(charts)("place: %s", (_, placed) => {
  it("puts no step on another, and the first step above all the others", () => {
    // GIVEN
    const [first, ...others] = placed.nodes;

    // WHEN
    const overlaps = placed.nodes.flatMap((a, at) => placed.nodes.slice(at + 1).filter((b) => !isApart(a, b)));
    const above = others.filter(({ y }) => y < first.y);

    // THEN
    expect(overlaps).toEqual([]);
    expect(above).toEqual([]);
  });

  it("keeps the text of every step in its box or its diamond", () => {
    // GIVEN
    const cornerOf = ({ x, y, width, height, lines }: PlacedNode): Point => ({
      x: x + width / 2 + Math.max(...lines.map(widthOf)) / 2,
      y: y + height / 2 + (lines.length * LINE_HEIGHT) / 2,
    });

    // WHEN
    const outside = placed.nodes.filter((node) =>
      node.node.shape === "diamond"
        ? reachOf(node, cornerOf(node)) > 1
        : cornerOf(node).x > node.x + node.width || cornerOf(node).y > node.y + node.height,
    );

    // THEN
    expect(outside.map(({ node }) => node.id)).toEqual([]);
  });

  it("draws every arrow from the outline of its step to the outline of the step that it names", () => {
    // WHEN
    const loose = placed.arrows.filter(
      ({ arrow, points }) =>
        points.length < 2 ||
        !isOnOutline(nodeIn(placed, arrow.from), points[0]) ||
        !isOnOutline(nodeIn(placed, arrow.to), points[points.length - 1]),
    );

    // THEN
    expect(loose.map(({ arrow }) => arrow.id)).toEqual([]);
  });

  it("gives the label of every arrow of a decision a place that is on no step", () => {
    // GIVEN
    const labeled = placed.arrows.filter(({ arrow }) => arrow.label !== undefined);
    const isIn = ({ x, y, width, height }: PlacedNode, point: Point) =>
      point.x > x && point.x < x + width && point.y > y && point.y < y + height;

    // WHEN
    const hidden = labeled.filter(({ label }) => label === undefined || placed.nodes.some((node) => isIn(node, label)));

    // THEN
    expect(hidden.map(({ arrow }) => arrow.id)).toEqual([]);
  });

  it("lets no two arrows cross, but for those that join on their way to one step", () => {
    // WHEN
    const crossings = placed.arrows.flatMap((one, at) =>
      placed.arrows
        .slice(at + 1)
        .filter((other) => other.arrow.to !== one.arrow.to)
        .filter((other) => partsOf(one).some((a) => partsOf(other).some((b) => crosses(a, b))))
        .map((other) => [one.arrow.id, other.arrow.id]),
    );

    // THEN
    expect(crossings).toEqual([]);
  });
});
