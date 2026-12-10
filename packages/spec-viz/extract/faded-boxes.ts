import { colorName, fadedColorName, moduleColors } from "../c4/colors.ts";
import type { Flowchart } from "./types.ts";

/** A box or a frame of a flowchart drawn faded, by its id, with the LikeC4 name of its faded color (see c4/colors.ts). */
export interface FadedBox {
  id: string;
  color: string;
}

/** What a page draws a flowchart as: its module, the part of the module the page is of, and the module's parts. */
export interface FlowOwner {
  /** The slug of the module of the page. */
  module: string;
  /** The part of the module the page is of (`storage/boundary`), or one of its child pages; none for another page. */
  part?: string;
  /** The parts of the module, each as `<module>/<part>` (`storage/btree`). */
  parts: string[];
}

/** The value that names a box or a frame of no module (a client, the server). */
export const externalValue = "external";

/**
 * The boxes and the frames (subgraphs) of the flowchart that `outside` names, keyed by their ids, each drawn faded with
 * the boxes and the frames inside it, by its value: the slug of another module than `own`'s, drawn in that module's
 * color made pale; `external` for one of no module, drawn in the neutral color made pale; or a part of `own`'s module
 * other than the page's part (`storage/btree`), drawn in the module's color made pale. Lists why one cannot be: an id
 * that is no box or frame of the flowchart, one inside a frame `outside` names, a value that is none of these, `own`'s
 * module, the page's part, or a part of the module on a page of no part (the module's, whose parts are its own).
 */
export function fadedBoxes(
  flowchart: Flowchart,
  outside: Record<string, string>,
  own: FlowOwner,
): { boxes: FadedBox[]; errors: string[] } {
  const members = new Map(flowchart.subgraphs.map((subgraph) => [subgraph.id, subgraph.members]));
  const ids = new Set([...flowchart.vertices.map((vertex) => vertex.id), ...members.keys()]);
  const inside = (id: string): string[] => (members.get(id) ?? []).flatMap((member) => [member, ...inside(member)]);
  const errors: string[] = [];
  const boxes = Object.entries(outside).flatMap(([id, value]) => {
    const frame = Object.keys(outside).find((other) => inside(other).includes(id));
    if (!ids.has(id)) errors.push(`${id} is no box or frame of the flowchart`);
    else if (frame !== undefined) errors.push(`${id} is inside the frame ${frame}, which outside names`);
    const color = fadedColor(value, own);
    if (color.error !== undefined) errors.push(`${id} ${color.error}`);
    return [id, ...inside(id)].map((box) => ({ id: box, color: color.name ?? "" }));
  });
  return errors.length > 0 ? { boxes: [], errors } : { boxes, errors };
}

function fadedColor(value: string, own: FlowOwner): { name?: string; error?: string } {
  if (value === externalValue) return { name: fadedColorName(undefined) };
  if (moduleColors[value] !== undefined) {
    if (value === own.module) return { error: `is of ${own.module}, the module of the page` };
    return { name: fadedColorName(colorName(value)) };
  }
  if (!own.parts.includes(value)) {
    return { error: `is of ${value}, which is no module's slug, ${externalValue} or a part of ${own.module}` };
  }
  if (value === own.part) return { error: `is of ${value}, the part of the page` };
  if (own.part === undefined) return { error: `is of ${value}, a part of ${own.module}, on a page of no part` };
  return { name: fadedColorName(colorName(own.module)) };
}
