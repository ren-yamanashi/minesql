import { backLinks } from "../overview/item/back-links";
import { itemRef, refsOfLinks, type ItemRef } from "../overview/item/item-ref";
import { linesText, reasonName } from "../overview/item/item-text";
import type { Items } from "../overview/item/items";

export type RationaleEntry = {
  id: string;
  element: ItemRef;
  on?: string;
  claim: string;
  /** Why the claim holds, or what it is for. Empty when the model has only the claim. */
  grounds: { name: string; text: string }[];
  /** The items the rationale names, and then the items that name it. */
  refs: ItemRef[];
  lines: string;
};

export type RationaleGroup = { section: string; rationales: RationaleEntry[] };

function entryOf(items: Items, id: string): RationaleEntry {
  const item = items.rationales[id];
  const because = (item.because ?? []).map((text) => ({ name: "理由", text }));
  const reasons = (item.reasons ?? []).map((reason) => ({ name: reasonName(reason), text: reason.text }));
  return {
    id,
    element: itemRef(items, "elements", item.of),
    on: item.on,
    claim: item.claim,
    grounds: [...because, ...reasons],
    refs: [...refsOfLinks(items, item.links), ...backLinks(items, `rationales.${id}`)],
    lines: linesText([item.source].flat().flatMap((source) => source.lines)),
  };
}

/** The rationales under the section of the specification that states them. */
export function rationaleGroups(items: Items): RationaleGroup[] {
  const sectionOf = (id: string): string => [items.rationales[id].source].flat()[0].section;
  const ids = Object.keys(items.rationales);
  return [...new Set(ids.map(sectionOf))].map((section) => ({
    section,
    rationales: ids.filter((id) => sectionOf(id) === section).map((id) => entryOf(items, id)),
  }));
}
