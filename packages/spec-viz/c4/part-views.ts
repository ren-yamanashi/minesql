import { fadedColorName, fadedHex, neutralColor } from "./colors.ts";
import type { C4Model, C4View, ViewInclude } from "./types.ts";

/**
 * The model with each view of the inside of a part (a further view of a module scoped to a part of it, see
 * module-view.ts) drawing faded the elements outside the part, as the other pages draw the elements their subject
 * exchanges with: all but the part, the elements inside it and the elements it is inside (the module's boundary). To
 * be made before the views of the child pages are made, whose views are scoped to an element too (see
 * element-views.ts).
 */
export function withFadedPartners(model: C4Model): C4Model {
  const colors = { ...model.colors };
  const colorOf = new Map(model.elements.map((element) => [element.fqn, element.color]));
  const fade = (entry: ViewInclude, part: string): ViewInclude => {
    const inside = entry.fqn === part || entry.fqn.startsWith(`${part}.`);
    if (inside || part.startsWith(`${entry.fqn}.`)) return entry;
    const base = colorOf.get(entry.fqn);
    const faded = fadedColorName(base);
    colors[faded] ??= fadedHex((base && model.colors[base]) ?? neutralColor);
    return { ...entry, faded };
  };
  const views = model.views.map((view): C4View => {
    const part = view.page === undefined ? undefined : view.of;
    return part === undefined ? view : { ...view, include: view.include.map((entry) => fade(entry, part)) };
  });
  return { ...model, colors, views };
}
