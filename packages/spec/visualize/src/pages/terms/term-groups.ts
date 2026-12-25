import { backLinks } from "../overview/item/back-links";
import { itemRef, refsOfLinks, type ItemRef } from "../overview/item/item-ref";
import { sourceText } from "../overview/item/item-text";
import type { Items } from "../overview/item/items";

export type TermEntry = {
  id: string;
  name: string;
  definition: string;
  /** The items the definition is written with. */
  uses: ItemRef[];
  /** The items that name the term. */
  usedBy: ItemRef[];
  source: string;
};

export type TermGroup = { element: ItemRef; terms: TermEntry[] };

/** The terms under the element they belong to, in the order the model lists the elements. */
export function termGroups(items: Items): TermGroup[] {
  const terms = Object.entries(items.terms);
  return Object.keys(items.elements)
    .map((element) => ({
      element: itemRef(items, "elements", element),
      terms: terms
        .filter(([, term]) => term.of === element)
        .map(([id, term]) => ({
          id,
          name: term.name,
          definition: term.definition,
          uses: refsOfLinks(items, term.links),
          usedBy: backLinks(items, `terms.${id}`),
          source: sourceText(term.source),
        })),
    }))
    .filter((group) => group.terms.length > 0);
}
