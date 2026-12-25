import { caseOfPart, casesOf, itemOf, partOfRule, ruleText, type Case, type Item } from "./items";
import { listOf, splitTarget, stepOfPart, type Link, type LinkKind, type Model } from "./types";

export type RelatedRule = {
  id: string;
  of: string;
  text: string;
  /** Every case of the rule, or only those the links name. */
  cases: Case[];
  /** The parts of the rule other than cases that the links name, in words. */
  parts: string[];
  /** The flows that tell what the rule does in detail. */
  flows: string[];
};

const namesFlow = (link: Link, flowId: string, step: string | undefined): boolean =>
  link.to === `flows.${flowId}` && stepOfPart(link.part) === step;

/** The rules whose links of the kind `as` name the step, each with the parts of the rule those links are from. */
const rulesLinkedTo = (
  model: Model,
  as: LinkKind,
  flowId: string,
  step: string | undefined,
): { id: string; from: (string | undefined)[] }[] =>
  Object.entries(model.rules).flatMap(([id, { links = [] }]) => {
    const naming = links.filter((link) => link.as === as && namesFlow(link, flowId, step));
    return naming.length === 0 ? [] : [{ id, from: naming.map((link) => link.from) }];
  });

const flowsDetailing = (model: Model, rule: string): string[] =>
  Object.entries(model.flows)
    .filter(([, { links = [] }]) => links.some((link) => link.as === "refines" && link.to === `rules.${rule}`))
    .map(([id]) => id);

/** `parts` are the parts of the rule that links name. The rule keeps every case when they name none of its cases. */
function relatedRule(model: Model, id: string, parts: (string | undefined)[]): RelatedRule {
  const rule = model.rules[id];
  const cases = parts.flatMap((part) => caseOfPart(rule, part) ?? []);
  return {
    id,
    of: rule.of,
    text: ruleText(rule),
    cases: cases.length > 0 ? cases : casesOf(rule),
    parts: parts.flatMap((part) => partOfRule(rule, part) ?? []),
    flows: flowsDetailing(model, id),
  };
}

export type RelatedRules = { title: string; rules: RelatedRule[] };

const groups: { as: LinkKind; title: string }[] = [
  { as: "refines", title: "細かく定める規則" },
  { as: "next", title: "ここへ進ませる規則" },
  { as: "precedes", title: "この前に当てる規則" },
  { as: "follows", title: "この後に当てる規則" },
  { as: "uses", title: "ここを使う規則" },
];

/**
 * The rules that name the step, or the whole flow when `step` is undefined, by what they are to it.
 * A rule whose links are from some of its cases keeps only those cases.
 */
export function rulesAbout(model: Model, flowId: string, step?: string): RelatedRules[] {
  return groups
    .map(({ as, title }) => ({
      title,
      rules: rulesLinkedTo(model, as, flowId, step).map(({ id, from }) => relatedRule(model, id, from)),
    }))
    .filter(({ rules }) => rules.length > 0);
}

/** The rules the step, or the flow, names with links of the kind `as`, with the cases it names of each. */
export function rulesNamedBy(model: Model, as: LinkKind, flowId: string, step?: string): RelatedRule[] {
  const flow = model.flows[flowId];
  const links = (step === undefined ? flow : flow.steps[step]).links ?? [];
  const byRule = Map.groupBy(
    links.filter((link) => link.as === as && splitTarget(link.to).kind === "rules"),
    (link) => splitTarget(link.to).key,
  );
  return [...byRule].map(([id, named]) =>
    relatedRule(
      model,
      id,
      named.map((link) => link.part),
    ),
  );
}

const itemKinds = ["elements", "relations", "terms", "layouts", "responsibilities"];

/** `refines` tells that a link between the item and the step, or the flow, is of the kind refines. */
export type RelatedItem = Item & { parts: string[]; refines: boolean };

/** The items other than rules and flows that the step, or the flow, names. One entry holds all parts of an item. */
export function itemsUsedBy(model: Model, flowId: string, step?: string): RelatedItem[] {
  const flow = model.flows[flowId];
  const links = (step === undefined ? flow : flow.steps[step]).links ?? [];
  const byItem = Map.groupBy(
    links.filter((link) => itemKinds.includes(splitTarget(link.to).kind)),
    (link) => link.to,
  );
  return [...byItem.values()].map((named) => {
    const items = named.map((link) => itemOf(model, link));
    // Links to different parts of one item share an entry, which then opens the item and not one of the parts
    const opensOne = new Set(items.map((item) => item.href)).size === 1;
    const { href } = opensOne ? items[0] : itemOf(model, { to: named[0].to });
    const refines = named.some((link) => link.as === "refines");
    return { ...items[0], href, parts: items.flatMap((item) => item.part ?? []), refines };
  });
}

const namingKinds = ["elements", "relations", "responsibilities", "terms", "rationales", "layouts"] as const;

/** The items other than rules and flows whose links name the step, or the whole flow when `step` is undefined. */
export function itemsNaming(model: Model, flowId: string, step?: string): RelatedItem[] {
  return namingKinds.flatMap((kind) =>
    Object.entries<{ links?: Link[] }>(model[kind]).flatMap(([id, { links = [] }]) => {
      const naming = links.filter((link) => namesFlow(link, flowId, step));
      if (naming.length === 0) return [];
      const refines = naming.some((link) => link.as === "refines");
      return [{ ...itemOf(model, { to: `${kind}.${id}` }), parts: [], refines }];
    }),
  );
}

/** Line numbers with runs written as ranges, such as "401–412, 420". */
export function lineRanges(lines: number[]): string {
  const starts = lines.filter((line) => !lines.includes(line - 1));
  const ends = lines.filter((line) => !lines.includes(line + 1));
  return starts.map((start, index) => (start === ends[index] ? `${start}` : `${start}–${ends[index]}`)).join(", ");
}

export const sourcesOf = (model: Model, flowId: string): { section: string; lines: string }[] =>
  listOf(model.flows[flowId].source).map(({ section, lines }) => ({ section, lines: lineRanges(lines) }));
