import { itemHref } from "../../item/item-href";
import { relationText } from "../../item/relation-text";
import { btreeModel } from "../../model/model";
import { titleOf } from "./headline";
import { ruleById, toList, type Link, type Rule } from "./model";
import { partLabel } from "./parts";

/** `note` says how the rule relates to the item when the heading of the list does not. Without `href` no page shows the item. */
export type Reference = { kind: string; title: string; href?: string; note?: string };

type Item = Record<string, unknown> & { links?: Link[]; name?: string };
type Section = Record<string, Item>;

const sections = btreeModel as unknown as Record<string, Section>;

const kinds: Record<string, { name: string }> = {
  elements: { name: "構成要素" },
  flows: { name: "流れ" },
  terms: { name: "語" },
  layouts: { name: "配置" },
  rules: { name: "規則" },
  relations: { name: "関係" },
  responsibilities: { name: "責務" },
  rationales: { name: "根拠" },
};

const orders: Record<string, string> = {
  follows: "この項目の後に行う",
  precedes: "この項目の前に行う",
  next: "この手順へ進み先を変える",
};

function titleOfItem(section: string, key: string, item: Item): string {
  if (section === "rules") return titleOf(ruleById.get(key) as Rule);
  if (section === "relations") return relationText(key);
  return String(item.name ?? item.claim ?? item.text);
}

function detailOf(item: Item, part: string): string | undefined {
  const [head, ...rest] = part.split(".");
  if (head !== "steps") return partLabel(part);
  const step = (item.steps as Record<string, { text?: string; question?: string }> | undefined)?.[rest.join(".")];
  return step?.text ?? step?.question;
}

/** What a link points at, or undefined when the model has no such item. */
export function referenceTo(to: string, part?: string): Reference | undefined {
  const dot = to.indexOf(".");
  const section = to.slice(0, dot);
  const key = to.slice(dot + 1);
  const item = sections[section]?.[key];
  const kind = kinds[section];
  if (item === undefined || kind === undefined) return undefined;
  const title = titleOfItem(section, key, item);
  const detail = part === undefined ? undefined : detailOf(item, part);
  return {
    kind: kind.name,
    title: detail === undefined ? title : `${title} (${detail})`,
    href: itemHref(to, part),
  };
}

function referenceOf({ to, part, from, as }: Link): Reference | undefined {
  const reference = referenceTo(to, part);
  if (reference === undefined) return undefined;
  const label = from === undefined ? undefined : partLabel(from);
  const notes = [label === undefined ? undefined : `この規則の「${label}」`, orders[as]];
  const note = notes.filter((text) => text !== undefined).join("、");
  return note === "" ? reference : { ...reference, note };
}

function unique(references: (Reference | undefined)[]): Reference[] {
  const found = references.filter((reference) => reference !== undefined);
  return [
    ...new Map(
      found.map((reference) => [`${reference.kind} ${reference.title} ${reference.note}`, reference]),
    ).values(),
  ];
}

/** The items the rule names, other than the ones it details. */
export const usedBy = (rule: Rule): Reference[] =>
  unique((rule.links ?? []).filter((link) => link.as !== "refines").map(referenceOf));

export const refinedBy = (rule: Rule): Reference[] =>
  unique((rule.links ?? []).filter((link) => link.as === "refines").map(referenceOf));

/** `part` and `from` are parts of the naming item, `targetPart` is the part of the named item. */
type Naming = { target: string; as: string; to: string; part?: string; from?: string; targetPart?: string };

const namings: Naming[] = Object.keys(kinds).flatMap((section) =>
  Object.entries(sections[section]).flatMap(([key, item]) => {
    const to = `${section}.${key}`;
    const own = toList(item.links).map((link) => ({
      target: link.to,
      as: link.as,
      to,
      from: link.from,
      targetPart: link.part,
    }));
    const steps = Object.entries((item.steps ?? {}) as Section).flatMap(([id, step]) =>
      toList(step.links).map((link) => ({
        target: link.to,
        as: link.as,
        to,
        part: `steps.${id}`,
        targetPart: link.part,
      })),
    );
    return [...own, ...steps];
  }),
);

function refinerOf({ to, part, from, targetPart }: Naming): Reference | undefined {
  const reference = referenceTo(to, part ?? from);
  if (reference === undefined || targetPart === undefined) return reference;
  return { ...reference, note: `この規則の「${partLabel(targetPart) ?? targetPart}」` };
}

/** The items that detail the rule, other than the rules that detail it as a whole, which the hierarchy lists. */
export const refinersOf = (rule: Rule): Reference[] =>
  unique(
    namings
      .filter((naming) => naming.target === `rules.${rule.id}` && naming.as === "refines")
      .filter((naming) => !naming.to.startsWith("rules.") || naming.from !== undefined)
      .map(refinerOf),
  );

const refKinds: Record<string, string> = { module: "モジュール", sdr: "決定の記録" };

/** The Japanese name of the kind of a `refs` entry, or the kind itself for a kind the page has no word for. */
export const refKindName = (kind: string): string => refKinds[kind] ?? kind;

/** The items that name the rule, other than the rules that detail it. */
export const usersOf = (rule: Rule): Reference[] =>
  unique(
    namings
      .filter((naming) => naming.target === `rules.${rule.id}` && naming.as !== "refines")
      .map((naming) => referenceTo(naming.to, naming.part)),
  );

export const sourceHref = (line: number): string =>
  `https://github.com/ren-yamanashi/minesql/blob/main/${btreeModel.module.file}?plain=1#L${line}`;
