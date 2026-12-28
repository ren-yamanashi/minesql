import { type Box, fit, type Size, type View } from "../../../map/view";
import { type Arrangement, arranged } from "./arrange";
import type { Graph } from "./graph";
import { place, type Placed } from "./layout";

const MARGIN = 16;
/** How large the diagram in a box is, against its real size, when it takes the place of the name in the box. */
const OPENS = 0.6;
const CLOSEST = 4;

/** The diagram of one level, and where it lies in the diagram of the outermost level. */
export type Sheet = {
  /** The element whose inside it shows. The outermost sheet has none. */
  id?: string;
  /** The outermost element first. */
  path: string[];
  placed: Placed;
  world: Box;
  /** The box that it opens in, which is as large as the diagram or larger. */
  around: Box;
  scale: number;
};

const sizeOf = ({ width, height }: Placed): Size => ({ width: width + 2 * MARGIN, height: height + 2 * MARGIN });

/** The diagram of the inside of an element, and those in its boxes. */
export type Drawing = { id?: string; placed: Placed; insides: Drawing[] };

/** The name of a diagram in the arrangement. */
export const keyOf = (id: string | undefined): string => id ?? "whole";

const sizesOf = (insides: Drawing[]) => new Map(insides.map(({ id, placed }) => [id ?? "", sizeOf(placed)]));

/** Draws the diagram of the level and those in its boxes that open. `graphAt` gives the diagram of a level by its box. */
export async function draw(graphAt: (id?: string) => Graph, arrangement: Arrangement, id?: string): Promise<Drawing> {
  const graph = graphAt(id);
  const opening = graph.boxes.filter(({ opens }) => opens);
  const insides = await Promise.all(opening.map((box) => draw(graphAt, arrangement, box.id)));
  const placed = await place(graph, sizesOf(insides));
  return { id, placed: arranged(placed, arrangement[keyOf(id)]), insides };
}

/** Places the boxes and the lines of the diagram alone, whatever the arrangement says. */
export function placeAlone({ placed: { boxes, lines }, insides }: Drawing): Promise<Placed> {
  return place({ boxes: boxes.map(({ box }) => box), lines: lines.map(({ line }) => line) }, sizesOf(insides));
}

const allOf = (drawing: Drawing): Drawing[] => [drawing, ...drawing.insides.flatMap(allOf)];

export function drawingIn(drawing: Drawing, id: string | undefined): Drawing {
  const found = allOf(drawing).find((one) => one.id === id);
  if (found === undefined) throw new Error(`unknown diagram: ${id}`);
  return found;
}

export const withPlaced = (drawing: Drawing, id: string | undefined, placed: Placed): Drawing =>
  drawing.id === id
    ? { ...drawing, placed }
    : { ...drawing, insides: drawing.insides.map((inside) => withPlaced(inside, id, placed)) };

/** Lays the diagram as large as it gets in the middle of the box, and the diagrams of its boxes in it. */
function lay({ id, placed, insides }: Drawing, around: Box, path: string[]): Sheet[] {
  const size = sizeOf(placed);
  const { scale } = fit({ x: 0, y: 0, ...size }, around);
  const world = {
    x: around.x + (around.width - size.width * scale) / 2,
    y: around.y + (around.height - size.height * scale) / 2,
    width: size.width * scale,
    height: size.height * scale,
  };
  const own = id === undefined ? path : [...path, id];
  const inner = insides.flatMap((inside) => {
    const box = placed.boxes.find((one) => one.box.id === inside.id);
    if (box === undefined) return [];
    const x = world.x + (box.x - placed.x + MARGIN) * scale;
    const y = world.y + (box.y - placed.y + MARGIN) * scale;
    return lay(inside, { x, y, width: box.width * scale, height: box.height * scale }, own);
  });
  return [{ id, path: own, placed, world, around, scale }, ...inner];
}

/** The diagrams of all the levels, each one after the one it lies in. */
export function layOut(drawing: Drawing): Sheet[] {
  const { x, y } = drawing.placed;
  return lay(drawing, { x, y, ...sizeOf(drawing.placed) }, []);
}

/** Where the point 0, 0 of the diagram lies. */
export const originOf = ({ world, placed, scale }: Sheet) => ({
  x: world.x + (MARGIN - placed.x) * scale,
  y: world.y + (MARGIN - placed.y) * scale,
});

/** Whether the reader is close enough to see the diagram in the box, which is so at least when it fills the window. */
export function isOpen({ id, world, scale }: Sheet, view: View, port: Size): boolean {
  if (id === undefined) return true;
  return view.scale >= Math.min(OPENS / scale, fit(world, port).scale * 0.9);
}

const holds = ({ x, y, width, height }: Box, at: { x: number; y: number }): boolean =>
  at.x >= x && at.x <= x + width && at.y >= y && at.y <= y + height;

/** The innermost diagram in the middle of the window, open or not. */
const middleOf = (sheets: Sheet[], view: View): Sheet =>
  sheets.filter(({ world }) => holds(world, view)).at(-1) ?? sheets[0];

/** Whether the diagram is half as large as when it fills the window, or larger. A smaller one is a part of what the reader looks at. */
const isNear = ({ id, world }: Sheet, view: View, port: Size): boolean =>
  id === undefined || view.scale >= fit(world, port).scale * 0.5;

/** The innermost open diagram in the middle of the window that is near, which is where the reader is. */
export const sheetAt = (sheets: Sheet[], view: View, port: Size): Sheet =>
  middleOf(
    sheets.filter((sheet) => isOpen(sheet, view, port) && isNear(sheet, view, port)),
    view,
  );

/** The scales the reader can zoom to: from a bit less than the whole to well into what is in the middle. */
export function limitsIn(sheets: Sheet[], view: View, port: Size): [number, number] {
  const whole = fit(sheets[0].world, port).scale;
  return [whole * 0.8, Math.max(whole, CLOSEST / middleOf(sheets, view).scale)];
}
