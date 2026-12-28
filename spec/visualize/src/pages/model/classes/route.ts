import type { Point, Rect } from "./layout";

export type Side = "top" | "bottom" | "left" | "right";
/** Where a line meets a box. */
export type Port = { point: Point; side: Side };

/** How far a line goes straight out of a box before it may turn, when it cannot go directly to the other box. */
const STUB = 18;
/** How far a line that is placed by hand stays from the corners. */
const CORNER = 6;

const outward: Record<Side, Point> = {
  top: { x: 0, y: -1 },
  bottom: { x: 0, y: 1 },
  left: { x: -1, y: 0 },
  right: { x: 1, y: 0 },
};

export const isVertical = (side: Side): boolean => side === "top" || side === "bottom";

export const clamp = (value: number, least: number, most: number): number =>
  least > most ? (least + most) / 2 : Math.min(most, Math.max(least, value));

/** The point of the side that is closest to the given one, `inset` away from the corners. */
export function onSide({ x, y, width, height }: Rect, side: Side, point: Point, inset = 0): Point {
  if (isVertical(side)) {
    return { x: clamp(point.x, x + inset, x + width - inset), y: side === "top" ? y : y + height };
  }
  return { x: side === "left" ? x : x + width, y: clamp(point.y, y + inset, y + height - inset) };
}

const distance = (a: Point, b: Point): number => Math.hypot(a.x - b.x, a.y - b.y);

/** The place on the edge of the box that is closest to the point. */
export function portAt(rect: Rect, point: Point, inset = 0): Port {
  const ports = (Object.keys(outward) as Side[]).map((side) => ({ side, point: onSide(rect, side, point, inset) }));
  return ports.reduce((best, one) => (distance(one.point, point) < distance(best.point, point) ? one : best));
}

export const isOnEdge = (rect: Rect, point: Point): boolean => distance(portAt(rect, point).point, point) < 1.5;

/** Whether the line goes out of both boxes, and not back through them. */
export function leaves(points: Point[], from: Side, to: Side): boolean {
  const goes = (start: Point, next: Point, side: Side) =>
    (next.x - start.x) * outward[side].x + (next.y - start.y) * outward[side].y > 0;
  return goes(points[0], points[1], from) && goes(points[points.length - 1], points[points.length - 2], to);
}

/** Leaves out the points where the line does not turn. */
export function tidy(points: Point[]): Point[] {
  const isSame = (a: number, b: number) => Math.abs(a - b) < 0.5;
  const apart = points.filter((one, at) => at === 0 || distance(one, points[at - 1]) >= 0.5);
  const turns = apart.filter((one, at) => {
    const [before, after] = [apart[at - 1], apart[at + 1]];
    if (before === undefined || after === undefined) return true;
    const isStraight = (axis: "x" | "y") => isSame(before[axis], one[axis]) && isSame(one[axis], after[axis]);
    return !isStraight("x") && !isStraight("y");
  });
  // A part that leans by less than a pixel would lean by a whole one once it is kept in whole numbers
  return turns.reduce<Point[]>((line, one) => {
    const before = line.at(-1);
    if (before === undefined) return [one];
    const [dx, dy] = [Math.abs(one.x - before.x), Math.abs(one.y - before.y)];
    return [...line, dx < dy ? { x: before.x, y: one.y } : { x: one.x, y: before.y }];
  }, []);
}

const flip = ({ x, y }: Point): Point => ({ x: y, y: x });
const flippedSides: Record<Side, Side> = { top: "left", left: "top", bottom: "right", right: "bottom" };
const flipPort = ({ point, side }: Port): Port => ({ point: flip(point), side: flippedSides[side] });

/** A line of level and upright parts from one port to the other, with as few turns as it takes. */
export function connect(from: Port, to: Port): Point[] {
  if (!isVertical(from.side)) return connect(flipPort(from), flipPort(to)).map(flip);
  const { point: p } = from;
  const { point: q } = to;
  const start = { x: p.x, y: p.y + outward[from.side].y * STUB };
  const end = { x: q.x + outward[to.side].x * STUB, y: q.y + outward[to.side].y * STUB };
  const middle = (p.x + q.x) / 2;
  const ways = isVertical(to.side)
    ? [
        ...[(p.y + q.y) / 2, Math.max(start.y, end.y), Math.min(start.y, end.y)].map((y) => [
          p,
          { x: p.x, y },
          { x: q.x, y },
          q,
        ]),
        [p, start, { x: middle, y: start.y }, { x: middle, y: end.y }, end, q],
      ]
    : [
        [p, { x: p.x, y: q.y }, q],
        [p, start, { x: end.x, y: start.y }, end, q],
      ];
  return tidy(ways.find((way) => leaves(way, from.side, to.side)) ?? ways[ways.length - 1]);
}

/** The sides on which two boxes face each other, in the middle of each. */
export function facing(from: Rect, to: Rect): [Port, Port] {
  const middle = (rect: Rect) => ({ x: rect.x + rect.width / 2, y: rect.y + rect.height / 2 });
  const port = (rect: Rect, side: Side): Port => ({ side, point: onSide(rect, side, middle(rect), CORNER) });
  if (from.y + from.height <= to.y) return [port(from, "bottom"), port(to, "top")];
  if (to.y + to.height <= from.y) return [port(from, "top"), port(to, "bottom")];
  if (from.x < to.x) return [port(from, "right"), port(to, "left")];
  return [port(from, "left"), port(to, "right")];
}

/** The place for the end of a line that the reader takes to the point. */
export const portNear = (rect: Rect, point: Point): Port => portAt(rect, point, CORNER);

/** Slides one part of the line aside. An end slides along its box, and does not leave it. */
export function slide(points: Point[], at: number, by: Point, from: Rect, to: Rect): Point[] {
  const axis = Math.abs(points[at].x - points[at + 1].x) < 0.5 ? "x" : "y";
  const length = axis === "x" ? "width" : "height";
  const keep = (value: number, rect: Rect) => clamp(value, rect[axis] + CORNER, rect[axis] + rect[length] - CORNER);
  let value = points[at][axis] + by[axis];
  if (at === 0) value = keep(value, from);
  if (at === points.length - 2) value = keep(value, to);
  const slid = points.map((point, one) => (one === at || one === at + 1 ? { ...point, [axis]: value } : point));
  const last = points[points.length - 1];
  return leaves(slid, portAt(from, points[0]).side, portAt(to, last).side) ? tidy(slid) : points;
}

/** The point at the share of the way along the line, from 0 to 1. */
export function pointAt(points: Point[], share: number): Point {
  const lengths = points.slice(1).map((point, at) => distance(points[at], point));
  let left = lengths.reduce((sum, length) => sum + length, 0) * share;
  for (const [at, length] of lengths.entries()) {
    if (left <= length && length > 0) {
      const [from, to] = [points[at], points[at + 1]];
      return { x: from.x + ((to.x - from.x) * left) / length, y: from.y + ((to.y - from.y) * left) / length };
    }
    left -= length;
  }
  return points[points.length - 1];
}

/** How far along the line, from 0 to 1, it comes closest to the point. */
export function shareAt(points: Point[], point: Point): number {
  let [passed, best, least] = [0, 0, Infinity];
  for (const [at, to] of points.slice(1).entries()) {
    const from = points[at];
    const closest = {
      x: clamp(point.x, Math.min(from.x, to.x), Math.max(from.x, to.x)),
      y: clamp(point.y, Math.min(from.y, to.y), Math.max(from.y, to.y)),
    };
    if (distance(closest, point) < least) {
      least = distance(closest, point);
      best = passed + distance(from, closest);
    }
    passed += distance(from, to);
  }
  return passed === 0 ? 0 : best / passed;
}
