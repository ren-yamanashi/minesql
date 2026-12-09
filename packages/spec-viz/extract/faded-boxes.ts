import { colorName, fadedColorName, moduleColors } from "../c4/colors.ts";
import type { Flowchart } from "./types.ts";

/** A box or a frame of a flowchart drawn faded, by its id, with the LikeC4 name of its faded color (see c4/colors.ts). */
export interface FadedBox {
  id: string;
  color: string;
}

/**
 * The boxes and the frames (subgraphs) of the flowchart that `outside` names as another module's, keyed by their ids
 * with the module's slug, each drawn faded in that module's color made pale, and a frame with the boxes and the frames
 * inside it. Lists why one cannot be: an id that is no box or frame of the flowchart, one inside a frame `outside`
 * names, a slug that is no module's, or the slug of `own`, the module the flowchart is of.
 */
export function fadedBoxes(
  flowchart: Flowchart,
  outside: Record<string, string>,
  own: string,
): { boxes: FadedBox[]; errors: string[] } {
  const members = new Map(flowchart.subgraphs.map((subgraph) => [subgraph.id, subgraph.members]));
  const ids = new Set([...flowchart.vertices.map((vertex) => vertex.id), ...members.keys()]);
  const inside = (id: string): string[] => (members.get(id) ?? []).flatMap((member) => [member, ...inside(member)]);
  const errors: string[] = [];
  const boxes = Object.entries(outside).flatMap(([id, slug]) => {
    const frame = Object.keys(outside).find((other) => inside(other).includes(id));
    if (!ids.has(id)) errors.push(`outside: ${id} is no box or frame of the flowchart`);
    else if (frame !== undefined) errors.push(`outside: ${id} is inside the frame ${frame}, which outside names`);
    if (moduleColors[slug] === undefined) errors.push(`outside: ${slug} is no module's slug`);
    else if (slug === own) errors.push(`outside: ${id} is of ${own}, the module the flowchart is of`);
    const color = fadedColorName(colorName(slug));
    return [id, ...inside(id)].map((box) => ({ id: box, color }));
  });
  return errors.length > 0 ? { boxes: [], errors } : { boxes, errors };
}
