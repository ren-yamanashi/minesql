import { itemHref } from "../../item/item-href";
import { relationText } from "../../item/relation-text";
import { fieldOfPart, type Item, type LayoutModel, type Link } from "./layout-model";

export const collections = {
  rules: "規則",
  layouts: "ほかの配置",
  elements: "構成要素",
  terms: "用語",
  flows: "流れ",
  responsibilities: "責務",
  rationales: "設計の理由",
  relations: "構成要素の関係",
} as const;

export type Collection = keyof typeof collections;

export type Reference = {
  collection: Collection;
  text: string;
  /** Undefined when no page shows the item. */
  href?: string;
  /** The item sets the details of what it refers to, rather than using it. */
  refines: boolean;
};

const splitTarget = (to: string): [string, string] => {
  const dot = to.indexOf(".");
  return [to.slice(0, dot), to.slice(dot + 1)];
};

const joined = (then: string | string[] | undefined): string => (Array.isArray(then) ? then.join("、") : (then ?? ""));

function ruleText(rule: Item): string {
  if (rule.shape === "reaction") {
    const when = rule.when === undefined ? "" : ` (${rule.when})`;
    return `${rule.on}${when} → ${joined(rule.then)}`;
  }
  return rule.statement ?? rule.name ?? rule.on ?? "";
}

/** The text and the page of an item, for every collection that can be linked from or to a layout. */
export function describe(model: LayoutModel, to: string, part?: string): Omit<Reference, "refines"> | undefined {
  const [collection, id] = splitTarget(to);
  if (!(collection in collections)) return undefined;
  const kind = collection as Collection;
  return { collection: kind, text: textOf(model, kind, id, part), href: itemHref(to, part) };
}

function textOf(model: LayoutModel, kind: Collection, id: string, part?: string): string {
  if (kind === "relations") return relationText(id);
  if (kind === "layouts") {
    const field = fieldOfPart(part);
    const name = model.layouts[id].name;
    return field === undefined ? name : `${name} の「${field}」`;
  }
  const item = model[kind][id];
  if (kind === "rules") return ruleText(item);
  const text = item.name ?? item.claim ?? item.text ?? id;
  if (kind === "terms") return `${text}: ${item.definition}`;
  if (kind === "flows") {
    const step = part?.startsWith("steps.") ? part.slice("steps.".length) : undefined;
    const named = step === undefined ? undefined : item.steps?.[step];
    const detail = named?.text ?? named?.question;
    return detail === undefined ? text : `${text}: ${detail}`;
  }
  if (kind === "elements") {
    const property = part?.replace(/^(kinds|attributes)\./, "");
    return property === undefined ? text : `${text} の「${property}」`;
  }
  return text;
}

type Origin = { to: string; part?: string; link: Link };

function linksOfModel(model: LayoutModel): Origin[] {
  return (Object.keys(collections) as Collection[]).flatMap((collection) =>
    Object.entries(model[collection] as Record<string, Item>).flatMap(([id, item]) => {
      const to = `${collection}.${id}`;
      const own = (item.links ?? []).map((link) => ({ to, part: link.from, link }));
      const steps = Object.entries(item.steps ?? {}).flatMap(([step, { links }]) =>
        (links ?? []).map((link) => ({ to, part: `steps.${step}`, link })),
      );
      return [...own, ...steps];
    }),
  );
}

function collect(references: (Reference | undefined)[]): Reference[] {
  const found = new Map<string, Reference>();
  for (const reference of references) {
    if (reference === undefined) continue;
    const key = `${reference.collection}\n${reference.text}`;
    if (!found.has(key) || reference.refines) found.set(key, reference);
  }
  const order = Object.keys(collections);
  return [...found.values()].sort(
    (a, b) => Number(b.refines) - Number(a.refines) || order.indexOf(a.collection) - order.indexOf(b.collection),
  );
}

/** Items that point at the layout, or at the given field of it. */
export function referencesTo(model: LayoutModel, layout: string, field?: string): Reference[] {
  const origins = linksOfModel(model).filter(
    ({ link }) => link.to === `layouts.${layout}` && fieldOfPart(link.part) === field,
  );
  return collect(
    origins.map(({ to, part, link }) => {
      const described = describe(model, to, part);
      return described && { ...described, refines: link.as === "refines" };
    }),
  );
}

/** Items that the layout points at. With a field, only the links that say they come from that field. */
export function referencesFrom(model: LayoutModel, layout: string, field?: string): Reference[] {
  const links = (model.layouts[layout].links ?? []).filter((link) => fieldOfPart(link.from) === field);
  return collect(
    links.map((link) => {
      const described = describe(model, link.to, link.part);
      return described && { ...described, refines: false };
    }),
  );
}
