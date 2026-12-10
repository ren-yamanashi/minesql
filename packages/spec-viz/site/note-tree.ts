import type { SectionPart } from "../extract/section-parts.ts";
import type { PageNote } from "./flows.ts";

/**
 * The parts as notes, each nested item under the nearest of the items it is nested in (its parent, its parent's
 * parent and so on) that is among the parts before it, or at the top when none is. A paragraph has no item nested in
 * it. `sections` are the parts of each section the parts are taken from, as written; an item of one section is not
 * nested in an item of another.
 */
export function noteTree(parts: SectionPart[], sections: SectionPart[][]): PageNote[] {
  const parents = parentItems(sections);
  const top: PageNote[] = [];
  const placed = new Map<SectionPart, PageNote>();
  for (const part of parts) {
    const note: PageNote = { text: part.text, children: [] };
    let under: PageNote | undefined;
    for (let item = parents.get(part); item !== undefined && !under; item = parents.get(item)) under = placed.get(item);
    (under?.children ?? top).push(note);
    placed.set(part, note);
  }
  return top;
}

/** The item each nested item of the sections is nested in: the last item before it in its section less deep than it. */
function parentItems(sections: SectionPart[][]): Map<SectionPart, SectionPart> {
  const parents = new Map<SectionPart, SectionPart>();
  for (const parts of sections) {
    const open: SectionPart[] = [];
    for (const part of parts) {
      if (part.kind !== "item") continue;
      const depth = part.depth ?? 0;
      while (open.length > depth) open.pop();
      const parent = open.at(-1);
      if (depth > 0 && parent) parents.set(part, parent);
      open.push(part);
    }
  }
  return parents;
}
