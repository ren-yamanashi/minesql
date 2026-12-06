import type { Anchor, Box, DrawioEdge, Point } from "./drawio.ts";

type Side = "left" | "right" | "top" | "bottom";
type Axis = "h" | "v";

interface End extends Point {
  side?: Side;
}

// LikeC4 starts a curved relation where the line from the element's center toward the first control point crosses
// 6px outside the element: a control point on the element's side would bend the line back toward the element.
const lead = 12;

/**
 * The control points of a relation drawn as in draw.io: a curve through the points where draw.io bends the line (for
 * a right-angled line, the corners of its route), leaving and entering the elements where draw.io does.
 */
export function controlPoints(edge: DrawioEdge, source: Box, target: Box): Point[] {
  const start = edge.exit
    ? anchorPoint(source, edge.exit)
    : edge.orthogonal
      ? toward(source, edge.waypoints[0])
      : undefined;
  const end = edge.entry
    ? anchorPoint(target, edge.entry)
    : edge.orthogonal
      ? toward(target, edge.waypoints.at(-1))
      : undefined;
  const route =
    edge.orthogonal && start && end
      ? rightAngled(start, edge.waypoints, end)
      : [...(start ? [start] : []), ...edge.waypoints, ...(end ? [end] : [])];
  const middle = route.filter((point) => point !== start && point !== end);
  const first = start && outside(start, middle[0] ?? end);
  const last = end && outside(end, middle.at(-1) ?? start);
  const points = [...(first ? [first] : []), ...middle, ...(last ? [last] : [])];
  return points.length > 0 ? points : [midpoint(center(source), center(target))];
}

function anchorPoint(box: Box, anchor: Anchor): End {
  const side =
    anchor.x === 0 ? "left" : anchor.x === 1 ? "right" : anchor.y === 0 ? "top" : anchor.y === 1 ? "bottom" : undefined;
  return {
    x: box.x + anchor.x * box.width + anchor.dx,
    y: box.y + anchor.y * box.height + anchor.dy,
    ...(side ? { side } : {}),
  };
}

/** Where a right-angled line without an anchor leaves the box: straight toward the point next to it. */
function toward(box: Box, point: Point | undefined): End | undefined {
  if (!point) return undefined;
  if (point.x >= box.x && point.x <= box.x + box.width) {
    return point.y < box.y
      ? { x: point.x, y: box.y, side: "top" }
      : { x: point.x, y: box.y + box.height, side: "bottom" };
  }
  if (point.y >= box.y && point.y <= box.y + box.height) {
    return point.x < box.x
      ? { x: box.x, y: point.y, side: "left" }
      : { x: box.x + box.width, y: point.y, side: "right" };
  }
  return undefined;
}

/** The end moved `lead` away from its side, or undefined when the line runs along the side rather than away from it. */
function outside(end: End, next: Point | undefined): Point | undefined {
  if (!end.side) return end;
  const [nx, ny] = normals[end.side];
  const moved = { x: end.x + nx * lead, y: end.y + ny * lead };
  if (next && (next.x - end.x) * nx + (next.y - end.y) * ny <= lead) return undefined;
  return moved;
}

const normals: Record<Side, [number, number]> = { left: [-1, 0], right: [1, 0], top: [0, -1], bottom: [0, 1] };

const near = (a: number, b: number) => Math.abs(a - b) < 1;
const axisOf = (side: Side | undefined): Axis | undefined =>
  side === "left" || side === "right" ? "h" : side === "top" || side === "bottom" ? "v" : undefined;

/**
 * The route draw.io draws for a right-angled line: from `start` across its side, through the waypoints, into `end`
 * across its side. Each turn keeps the heading until the next point is reached on one axis.
 */
function rightAngled(start: End, waypoints: Point[], end: End): Point[] {
  const route: Point[] = [start];
  let heading = axisOf(start.side);
  const step = (point: Point) => {
    const current = route.at(-1) ?? start;
    if (near(current.x, point.x) || near(current.y, point.y)) {
      heading = near(current.y, point.y) ? "h" : "v";
      route.push(point);
      return;
    }
    heading ??= Math.abs(point.x - current.x) >= Math.abs(point.y - current.y) ? "h" : "v";
    route.push(heading === "h" ? { x: point.x, y: current.y } : { x: current.x, y: point.y }, point);
    heading = heading === "h" ? "v" : "h";
  };
  for (const point of waypoints) step(point);
  const current = route.at(-1) ?? start;
  const arrive = axisOf(end.side);
  if (!arrive || near(current.x, end.x) || near(current.y, end.y)) {
    step(end);
    return route;
  }
  if (heading === arrive) {
    const half = arrive === "v" ? (current.y + end.y) / 2 : (current.x + end.x) / 2;
    route.push(
      ...(arrive === "v"
        ? [
            { x: current.x, y: half },
            { x: end.x, y: half },
          ]
        : [
            { x: half, y: current.y },
            { x: half, y: end.y },
          ]),
    );
  } else {
    route.push(arrive === "v" ? { x: end.x, y: current.y } : { x: current.x, y: end.y });
  }
  route.push(end);
  return route;
}

function center(box: Box): Point {
  return { x: box.x + box.width / 2, y: box.y + box.height / 2 };
}

function midpoint(a: Point, b: Point): Point {
  return { x: (a.x + b.x) / 2, y: (a.y + b.y) / 2 };
}
