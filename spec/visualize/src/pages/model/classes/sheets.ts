import { type Box, fit, type Size, type View } from "../../../map/view";
import { childrenOf, type ClassModel, graphOf } from "./graph";
import { place, type Placed } from "./layout";

const MARGIN = 16;
/** How large the diagram in a box is, against its real size, when it takes the place of the names in the box. */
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

type Drawing = { id?: string; placed: Placed; insides: Drawing[] };

async function draw(model: ClassModel, id?: string): Promise<Drawing> {
  const opening = childrenOf(model, id).filter((child) => childrenOf(model, child).length > 0);
  const insides = await Promise.all(opening.map((child) => draw(model, child)));
  const sizes = new Map(insides.map((inside) => [inside.id ?? "", sizeOf(inside.placed)]));
  return { id, placed: await place(graphOf(model, id), sizes), insides };
}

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
    const x = world.x + (box.x + MARGIN) * scale;
    const y = world.y + (box.y + MARGIN) * scale;
    return lay(inside, { x, y, width: box.width * scale, height: box.height * scale }, own);
  });
  return [{ id, path: own, placed, world, around, scale }, ...inner];
}

/** The diagrams of all the levels, each one after the one it lies in. */
export async function sheetsOf(model: ClassModel): Promise<Sheet[]> {
  const drawing = await draw(model);
  return lay(drawing, { x: 0, y: 0, ...sizeOf(drawing.placed) }, []);
}

/** Where the point 0, 0 of the diagram lies. */
export const originOf = ({ world, scale }: Sheet) => ({ x: world.x + MARGIN * scale, y: world.y + MARGIN * scale });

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

/** The innermost open diagram in the middle of the window, which is where the reader is. */
export const sheetAt = (sheets: Sheet[], view: View, port: Size): Sheet =>
  middleOf(
    sheets.filter((sheet) => isOpen(sheet, view, port)),
    view,
  );

/** The scales the reader can zoom to: from a bit less than the whole to well into what is in the middle. */
export function limitsIn(sheets: Sheet[], view: View, port: Size): [number, number] {
  const whole = fit(sheets[0].world, port).scale;
  return [whole * 0.8, Math.max(whole, CLOSEST / middleOf(sheets, view).scale)];
}
