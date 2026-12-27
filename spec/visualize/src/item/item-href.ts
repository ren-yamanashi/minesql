import { btreeModel } from "../model/model";
import { href } from "../route/route";

type Body = {
  of?: string;
  fields?: { name: string }[];
};

const collections = btreeModel as unknown as Record<string, Record<string, Body> | undefined>;

/** The collection and the id in a name of an item like "rules.search-mode". */
export function splitTarget(to: string): { kind: string; id: string } {
  const dot = to.indexOf(".");
  return dot < 0 ? { kind: to, id: "" } : { kind: to.slice(0, dot), id: to.slice(dot + 1) };
}

/** The name in a part like "fields.レベル", when the part is of the given field. */
const nameIn = (part: string | undefined, field: string): string | undefined =>
  part?.startsWith(`${field}.`) ? part.slice(field.length + 1) : undefined;

const hasRules = (element: string): boolean =>
  Object.values(collections.rules ?? {}).some((rule) => rule.of === element);

/** The rules of the element, or of the nearest one around it that has rules. */
function elementHref(id: string): string | undefined {
  if (hasRules(id)) return href("rules", { element: id });
  const dot = id.lastIndexOf(".");
  return dot < 0 ? undefined : elementHref(id.slice(0, dot));
}

/**
 * The URL that shows an item of the model, the same from every page.
 * `to` names the item like "layouts.page-header", and `part` a part of it like "fields.レベル".
 * Undefined when the model has no such item, or no page shows items of its collection.
 */
export function itemHref(to: string, part?: string): string | undefined {
  const { kind, id } = splitTarget(to);
  const item = collections[kind]?.[id];
  if (item === undefined) return undefined;
  switch (kind) {
    case "elements":
      return elementHref(id);
    case "rules":
      return href("rules", { element: item.of, rule: id });
    case "layouts": {
      const field = nameIn(part, "fields");
      return href("layouts", {
        layout: id,
        field: item.fields?.some(({ name }) => name === field) ? field : undefined,
      });
    }
    case "terms":
      return href("terms", { term: id });
    default:
      return undefined;
  }
}
