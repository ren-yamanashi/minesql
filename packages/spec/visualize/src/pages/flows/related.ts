import { caseOfPart, casesOf, itemOf, ruleText, type Case, type Item } from "./items";
import { listOf, splitTarget, stepOfPart, type LinkKind, type Model } from "./types";

export type RelatedRule = {
  id: string;
  of: string;
  text: string;
  /** Every case of the rule, or only those the step names. */
  cases: Case[];
  /** The flows that tell what the rule does in detail. */
  flows: string[];
};

const rulesLinkedTo = (model: Model, as: LinkKind, flowId: string, step: string | undefined): string[] =>
  Object.entries(model.rules)
    .filter(([, { links = [] }]) =>
      links.some((link) => link.as === as && link.to === `flows.${flowId}` && stepOfPart(link.part) === step),
    )
    .map(([id]) => id);

const flowsDetailing = (model: Model, rule: string): string[] =>
  Object.entries(model.flows)
    .filter(([, { links = [] }]) => links.some((link) => link.as === "refines" && link.to === `rules.${rule}`))
    .map(([id]) => id);

function relatedRule(model: Model, id: string, cases: Case[]): RelatedRule {
  const rule = model.rules[id];
  return { id, of: rule.of, text: ruleText(rule), cases, flows: flowsDetailing(model, id) };
}

export type RelatedRules = { title: string; rules: RelatedRule[] };

const groups: { as: LinkKind; title: string }[] = [
  { as: "refines", title: "細かく定める規則" },
  { as: "next", title: "ここへ進ませる規則" },
  { as: "precedes", title: "この前に当てる規則" },
  { as: "follows", title: "この後に当てる規則" },
];

/** The rules that name the step, or the whole flow when `step` is undefined, by what they are to it. */
export function rulesAbout(model: Model, flowId: string, step?: string): RelatedRules[] {
  return groups
    .map(({ as, title }) => ({
      title,
      rules: rulesLinkedTo(model, as, flowId, step).map((id) => relatedRule(model, id, casesOf(model.rules[id]))),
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
  return [...byRule].map(([id, named]) => {
    const cases = named.flatMap((link) => caseOfPart(model.rules[id], link.part) ?? []);
    return relatedRule(model, id, cases.length > 0 ? cases : casesOf(model.rules[id]));
  });
}

const itemKinds = ["elements", "relations", "terms", "layouts", "responsibilities"];

export type RelatedItem = Item & { parts: string[] };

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
    return { ...items[0], href, parts: items.flatMap((item) => item.part ?? []) };
  });
}

/** Line numbers with runs written as ranges, such as "401–412, 420". */
export function lineRanges(lines: number[]): string {
  const starts = lines.filter((line) => !lines.includes(line - 1));
  const ends = lines.filter((line) => !lines.includes(line + 1));
  return starts.map((start, index) => (start === ends[index] ? `${start}` : `${start}–${ends[index]}`)).join(", ");
}

export const sourcesOf = (model: Model, flowId: string): { section: string; lines: string }[] =>
  listOf(model.flows[flowId].source).map(({ section, lines }) => ({ section, lines: lineRanges(lines) }));
