import { itemHref } from "../../../item/item-href";
import { relationText } from "../../../item/relation-text";
import type { ItemKind, Items, Link, Rule } from "./items";

/** An item that a link names, with what a page needs to show it. Parts are the named parts of the item. */
export type ItemRef = { kind: ItemKind; id: string; label: string; href?: string; parts: string[] };

export type ItemGroup = { kind: ItemKind; name: string; refs: ItemRef[] };

/** The names of the kinds, in the order the pages list them. */
export const kindNames: Record<ItemKind, string> = {
  flows: "流れ",
  rules: "規則",
  layouts: "配置",
  elements: "構成要素",
  relations: "関係",
  terms: "語",
  responsibilities: "責務",
  rationales: "根拠",
};

const kinds = Object.keys(kindNames) as ItemKind[];

export function parseTo(to: string): { kind: ItemKind; id: string } {
  const dot = to.indexOf(".");
  const kind = kinds.find((candidate) => candidate === to.slice(0, dot));
  if (kind === undefined) throw new Error(`unknown kind of item: ${to}`);
  return { kind, id: to.slice(dot + 1) };
}

function ruleLabel(rule: Rule): string {
  if (rule.name !== undefined) return rule.name;
  if (rule.statement !== undefined) return rule.statement;
  const situation = [rule.on, rule.when].filter((text) => text !== undefined).join("、");
  if (rule.then === undefined) return `${situation} (場合分け)`;
  return `${situation} → ${[rule.then].flat().join("、")}`;
}

function labelOf(items: Items, kind: ItemKind, id: string): string {
  switch (kind) {
    case "rules":
      return ruleLabel(items.rules[id]);
    case "relations":
      return relationText(id);
    case "responsibilities":
      return items.responsibilities[id].name ?? items.responsibilities[id].text;
    case "rationales":
      return items.rationales[id].claim;
    default:
      return items[kind][id].name;
  }
}

/** `part` is the one part of the item that the link opens, like "steps.split". */
export function itemRef(items: Items, kind: ItemKind, id: string, parts: string[] = [], part?: string): ItemRef {
  if (items[kind][id] === undefined) throw new Error(`unknown item: ${kind}.${id}`);
  return { kind, id, label: labelOf(items, kind, id), href: itemHref(`${kind}.${id}`, part), parts };
}

/** The part to open when all the links to an item name the same one. */
export function onlyPart(parts: (string | undefined)[]): string | undefined {
  const named = [...new Set(parts)];
  return named.length === 1 ? named[0] : undefined;
}

/** The name in a part like "kinds.リーフノード". A part like "cases.2" is a position and has no name. */
function partName(part: string): string | undefined {
  const name = part.slice(part.indexOf(".") + 1);
  return /^\d+$/.test(name) ? undefined : name;
}

/** The items the links name, each item once with all of its named parts. */
export function refsOfLinks(items: Items, links: Link[] = []): ItemRef[] {
  const names = [...new Set(links.map((link) => link.to))];
  return names.map((to) => {
    const { kind, id } = parseTo(to);
    const named = links.filter((link) => link.to === to).map((link) => link.part);
    const parts = named.flatMap((part) => (part !== undefined ? [partName(part)] : []));
    return itemRef(items, kind, id, [...new Set(parts.filter((part) => part !== undefined))], onlyPart(named));
  });
}

export function groupByKind(refs: ItemRef[]): ItemGroup[] {
  return kinds
    .map((kind) => ({ kind, name: kindNames[kind], refs: refs.filter((ref) => ref.kind === kind) }))
    .filter((group) => group.refs.length > 0);
}
