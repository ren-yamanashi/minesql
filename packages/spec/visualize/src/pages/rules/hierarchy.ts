import { ruleById, rules, type Link, type Rule } from "./model";

const RULE_PREFIX = "rules.";

/** The items a rule as a whole is a case, an exception or a detail of. */
export function refinedLinks(rule: Rule): Link[] {
  // A link with `from` says that one part of the rule is a detail, which does not make the whole rule one
  return (rule.links ?? []).filter((link) => link.as === "refines" && link.from === undefined);
}

export function parentsOf(rule: Rule): Rule[] {
  const ids = refinedLinks(rule)
    .filter((link) => link.to.startsWith(RULE_PREFIX))
    .map((link) => link.to.slice(RULE_PREFIX.length));
  return [...new Set(ids)].flatMap((id) => ruleById.get(id) ?? []);
}

const children = new Map<string, Rule[]>();
for (const rule of rules) {
  for (const parent of parentsOf(rule)) {
    children.set(parent.id, [...(children.get(parent.id) ?? []), rule]);
  }
}

export const childrenOf = (rule: Rule): Rule[] => children.get(rule.id) ?? [];

/** The rules of a set that detail no other rule of the same set. */
export function coarsestOf(scope: readonly Rule[]): Rule[] {
  const ids = new Set(scope.map((rule) => rule.id));
  return scope.filter((rule) => !parentsOf(rule).some((parent) => ids.has(parent.id)));
}

/** The ids from one of the given roots down to the rule, or undefined when no root leads to it. */
export function trailTo(rule: Rule, roots: readonly Rule[]): string[] | undefined {
  if (roots.some((root) => root.id === rule.id)) return [rule.id];
  for (const parent of parentsOf(rule)) {
    const trail = trailTo(parent, roots);
    if (trail !== undefined) return [...trail, rule.id];
  }
  return undefined;
}
