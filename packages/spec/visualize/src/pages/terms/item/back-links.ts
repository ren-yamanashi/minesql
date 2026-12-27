import { itemRef, kindNames, onlyPart, type ItemRef } from "./item-ref";
import type { ItemKind, Items, Link } from "./items";

const names = (links: Link[] | undefined, to: string): boolean => (links ?? []).some((link) => link.to === to);

/** The items whose links name the given one (e.g. "terms.owner"). The parts of a flow are its steps that do. */
export function backLinks(items: Items, to: string): ItemRef[] {
  const kinds = Object.keys(kindNames) as ItemKind[];
  return kinds.flatMap((kind) =>
    Object.keys(items[kind]).flatMap((id) => {
      const steps = kind === "flows" ? Object.entries(items.flows[id].steps) : [];
      const naming = steps.filter(([, step]) => names(step.links, to));
      const parts = naming.map(([, step]) => step.text ?? step.question ?? "");
      const isNamedByItem = names(items[kind][id].links, to);
      if (parts.length === 0 && !isNamedByItem) return [];
      const opened = [...naming.map(([step]) => `steps.${step}`), ...(isNamedByItem ? [undefined] : [])];
      return [itemRef(items, kind, id, parts, onlyPart(opened))];
    }),
  );
}
