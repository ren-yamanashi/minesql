import { isFrameLike } from "./graph";
import { framePadding, leastSize, type Placed, type PlacedBox, type PlacedLine, type Point, type Rect } from "./layout";
import {
  connect,
  facing,
  isOnEdge,
  isVertical,
  leaves,
  onSide,
  pointAt,
  portAt,
  portNear,
  shareAt,
  slide,
  tidy,
} from "./route";

/** Where the boxes and the lines of one diagram were put by hand. */
export type Saved = {
  boxes: Record<string, Rect>;
  lines: Record<string, { points: Point[]; label?: Point }>;
};
/** The diagrams arranged by hand, by the element whose inside they show. The outermost one is `whole`. */
export type Arrangement = Record<string, Saved | undefined>;

/** What the reader has under the pointer. */
export type Grab =
  | { kind: "box"; id: string }
  | { kind: "corner"; id: string; isFirst: boolean }
  | { kind: "part"; id: string; at: number }
  | { kind: "end"; id: string; isFirst: boolean }
  | { kind: "label"; id: string };

const GRID = 4;
const ROOM = 12;

const onGrid = (value: number): number => Math.round(value / GRID) * GRID;
const add = (a: Point, b: Point): Point => ({ x: a.x + b.x, y: a.y + b.y });
const minus = (a: Point, b: Point): Point => ({ x: a.x - b.x, y: a.y - b.y });
const isSame = (a: Point, b: Point): boolean => Math.abs(a.x - b.x) < 0.01 && Math.abs(a.y - b.y) < 0.01;

/** The smallest box around the others. */
function around(rects: Rect[]): Rect {
  const x = Math.min(...rects.map((one) => one.x));
  const y = Math.min(...rects.map((one) => one.y));
  const right = Math.max(...rects.map((one) => one.x + one.width));
  const bottom = Math.max(...rects.map((one) => one.y + one.height));
  return { x, y, width: right - x, height: bottom - y };
}

const rectOf = ({ x, y, width, height }: Rect): Rect => ({ x, y, width, height });

/** Whether the reader chooses the size, and not the text in the box. */
export const isSizable = ({ box }: PlacedBox): boolean => isFrameLike(box) || box.inside.length > 0;

/** The least that the box must cover: the boxes in it with some room, if there are any. */
function leastOf({ box }: PlacedBox, boxes: PlacedBox[]): Rect | undefined {
  const inner = boxes.filter((one) => one.box.frame === box.id);
  if (inner.length === 0) return undefined;
  const { x, y, width, height } = around(inner);
  const { top, side, bottom } = framePadding(box, width);
  return { x: x - side, y: y - top, width: width + 2 * side, height: height + top + bottom };
}

/** Makes the frames large enough for the boxes in them, from the innermost out. */
function grown(boxes: PlacedBox[]): PlacedBox[] {
  const result = [...boxes];
  for (let at = result.length - 1; at >= 0; at--) {
    const least = isFrameLike(result[at].box) ? leastOf(result[at], result) : undefined;
    if (least !== undefined) result[at] = { ...result[at], ...around([result[at], least]) };
  }
  return result;
}

const boxIn = ({ boxes }: Placed, id: string): PlacedBox => {
  const found = boxes.find(({ box }) => box.id === id);
  if (found === undefined) throw new Error(`unknown box: ${id}`);
  return found;
};

/** Gives the line its new way, and takes the label along with the place on the line that it is closest to. */
function withPoints(placed: PlacedLine, points: Point[]): PlacedLine {
  const { label } = placed;
  if (label === undefined) return { ...placed, points };
  const share = shareAt(placed.points, { x: label.x + label.width / 2, y: label.y + label.height / 2 });
  const by = minus(pointAt(points, share), pointAt(placed.points, share));
  return { ...placed, points, label: { ...label, ...add(label, by) } };
}

/** Where the end of a line goes when its box is moved or takes another size. */
function endOn(point: Point, before: Rect, after: Rect): Point {
  const isMoved = before.width === after.width && before.height === after.height;
  return onSide(after, portAt(before, point).side, isMoved ? add(point, minus(after, before)) : point);
}

/** Keeps the line on its two boxes and its turns where they are, as far as that goes. */
function follow(placed: PlacedLine, before: Placed, after: Placed): PlacedLine {
  const { points, line } = placed;
  const last = points[points.length - 1];
  const [from, to] = [boxIn(before, line.from), boxIn(before, line.to)];
  const start = endOn(points[0], from, boxIn(after, line.from));
  const end = endOn(last, to, boxIn(after, line.to));
  const by = minus(start, points[0]);
  if (isSame(by, minus(end, last))) {
    return isSame(by, { x: 0, y: 0 })
      ? placed
      : withPoints(
          placed,
          points.map((point) => add(point, by)),
        );
  }
  const sides = [portAt(from, points[0]).side, portAt(to, last).side] as const;
  if (points.length > 2) {
    const way = [start, ...points.slice(1, -1), end];
    const next = way.length - 2;
    way[1] = { ...way[1], ...(isVertical(sides[0]) ? { x: start.x } : { y: start.y }) };
    way[next] = { ...way[next], ...(isVertical(sides[1]) ? { x: end.x } : { y: end.y }) };
    if (leaves(way, ...sides)) return withPoints(placed, tidy(way));
  }
  return withPoints(placed, connect({ point: start, side: sides[0] }, { point: end, side: sides[1] }));
}

function withBoxes(placed: Placed, boxes: PlacedBox[]): Placed {
  const next = { ...placed, boxes: grown(boxes) };
  return { ...next, lines: placed.lines.map((line) => follow(line, placed, next)) };
}

function moveBox(placed: Placed, id: string, by: Point): Placed {
  const box = boxIn(placed, id);
  const moved = minus({ x: onGrid(box.x + by.x), y: onGrid(box.y + by.y) }, box);
  const isIn = (one: PlacedBox): boolean =>
    one.box.id === id || (one.box.frame !== undefined && isIn(boxIn(placed, one.box.frame)));
  return withBoxes(
    placed,
    placed.boxes.map((one) => (isIn(one) ? { ...one, ...add(one, moved) } : one)),
  );
}

function moveCorner(placed: Placed, id: string, isFirst: boolean, by: Point): Placed {
  const box = boxIn(placed, id);
  const end = { x: box.x + box.width, y: box.y + box.height };
  const least = leastSize(box.box);
  const x = isFirst ? Math.min(onGrid(box.x + by.x), end.x - least.width) : box.x;
  const y = isFirst ? Math.min(onGrid(box.y + by.y), end.y - least.height) : box.y;
  const right = isFirst ? end.x : Math.max(onGrid(end.x + by.x), box.x + least.width);
  const bottom = isFirst ? end.y : Math.max(onGrid(end.y + by.y), box.y + least.height);
  const size = { x, y, width: right - x, height: bottom - y };
  return withBoxes(
    placed,
    placed.boxes.map((one) => (one === box ? { ...one, ...size } : one)),
  );
}

function moveLine(placed: Placed, one: PlacedLine, grab: Grab, by: Point): PlacedLine {
  const [from, to] = [boxIn(placed, one.line.from), boxIn(placed, one.line.to)];
  const { points, label } = one;
  if (grab.kind === "label") return label === undefined ? one : { ...one, label: { ...label, ...add(label, by) } };
  if (grab.kind === "part") return withPoints(one, slide(points, grab.at, by, from, to));
  if (grab.kind !== "end") return one;
  const [first, last] = [points[0], points[points.length - 1]];
  const start = grab.isFirst ? portNear(from, add(first, by)) : { point: first, side: portAt(from, first).side };
  const end = grab.isFirst ? { point: last, side: portAt(to, last).side } : portNear(to, add(last, by));
  return withPoints(one, connect(start, end));
}

/** The diagram after what was grabbed is moved. Its bounds stay, so that it does not jump under the pointer. */
export function moved(placed: Placed, grab: Grab, by: Point): Placed {
  if (grab.kind === "box") return moveBox(placed, grab.id, by);
  if (grab.kind === "corner") return moveCorner(placed, grab.id, grab.isFirst, by);
  const lines = placed.lines.map((one) => (one.line.id === grab.id ? moveLine(placed, one, grab, by) : one));
  return { ...placed, lines };
}

/** Fits the bounds of the diagram to what is in it. */
export function bounded(placed: Placed): Placed {
  const points = placed.lines.flatMap(({ points }) => points.map((point) => ({ ...point, width: 0, height: 0 })));
  const labels = placed.lines.flatMap(({ label }) => label ?? []);
  const { x, y, width, height } = around([...placed.boxes, ...points, ...labels]);
  return { ...placed, x: x - ROOM, y: y - ROOM, width: width + 2 * ROOM, height: height + 2 * ROOM };
}

/** What to keep of the diagram, in whole numbers. */
export function savedOf({ boxes, lines }: Placed): Saved {
  const whole = ({ x, y }: Point): Point => ({ x: Math.round(x), y: Math.round(y) });
  const wholeRect = (rect: Rect): Rect => {
    const start = whole(rect);
    const end = whole({ x: rect.x + rect.width, y: rect.y + rect.height });
    return { ...start, width: end.x - start.x, height: end.y - start.y };
  };
  return {
    boxes: Object.fromEntries(boxes.map((one) => [one.box.id, wholeRect(one)])),
    lines: Object.fromEntries(
      lines.map(({ line, points, label }) => [line.id, { points: points.map(whole), label: label && whole(label) }]),
    ),
  };
}

/** Puts the boxes and the lines where they were kept. What the model got since then goes below, for the reader to place. */
export function arranged(placed: Placed, saved: Saved | undefined): Placed {
  if (saved === undefined) return placed;
  const known = placed.boxes.flatMap(({ box }) => saved.boxes[box.id] ?? []);
  if (known.length === 0) return placed;
  const { x, y, height } = around(known);
  const next = { x, y: y + height + 40 };
  const boxes = placed.boxes.map((one): PlacedBox => {
    const kept = saved.boxes[one.box.id];
    if (kept !== undefined) return { ...one, ...(isSizable(one) ? rectOf(kept) : { x: kept.x, y: kept.y }) };
    // A new frame starts from a box in it, and grows around the others
    const inner = placed.boxes.find(({ box }) => box.frame === one.box.id && saved.boxes[box.id] !== undefined);
    if (isFrameLike(one.box) && inner !== undefined) return { ...one, ...rectOf(saved.boxes[inner.box.id]) };
    const put = { ...one, ...next };
    next.x += one.width + 28;
    return put;
  });
  const result = { ...placed, boxes: grown(boxes) };
  const lines = placed.lines.map((one): PlacedLine => {
    const [from, to] = [boxIn(result, one.line.from), boxIn(result, one.line.to)];
    const kept = saved.lines[one.line.id];
    const isKept = kept && isOnEdge(from, kept.points[0]) && isOnEdge(to, kept.points[kept.points.length - 1]);
    const line = withPoints(one, isKept ? kept.points : connect(...facing(from, to)));
    return isKept && line.label && kept.label ? { ...line, label: { ...line.label, ...kept.label } } : line;
  });
  return bounded({ ...result, lines });
}
