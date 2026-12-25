import { btreeModel } from "../../model/model";
import { formInfo, forms } from "./forms";
import { coarsestOf, refinedLinks, trailTo } from "./hierarchy";
import { elements, ruleById, rules, type Form, type Rule } from "./model";
import { referenceTo } from "./references";

export type Scope = {
  element?: string;
  form?: Form;
  rule?: Rule;
  matched: Rule[];
  roots: Rule[];
  /** The rules to open, from a root down to the named rule. */
  trail: string[];
};

export type Grouping = "facet" | "target";
export type Group = { key: string; title: string; question?: string; rules: Rule[] };

function filter(element: string | undefined, form: Form | undefined): Rule[] {
  return rules.filter(
    (rule) => (element === undefined || rule.of === element) && (form === undefined || rule.shape === form),
  );
}

/** What the params of the route ask for. Values the model does not have are ignored. */
export function scopeOf(params: URLSearchParams): Scope {
  const named = params.get("element") ?? "";
  const element = elements.find(({ id }) => id === named)?.id;
  const form = forms.find((info) => info.form === params.get("form"))?.form;
  const rule = ruleById.get(params.get("rule") ?? "");
  // An element of the model without rules is a scope with nothing in it, not the scope of all the elements
  if (element === undefined && rule === undefined && named in btreeModel.elements)
    return { element: named, form, matched: [], roots: [], trail: [] };
  const matched = filter(element, form);
  const roots = coarsestOf(matched);
  if (rule === undefined) return { element, form, matched, roots, trail: [] };

  const isFiltered = element !== undefined || form !== undefined;
  const trail = isFiltered ? trailTo(rule, roots) : undefined;
  if (trail !== undefined) return { element, form, rule, matched, roots, trail };

  // A link may name only the rule, or a rule outside the filters, and the rule must be on the screen either way
  const own = filter(rule.of, undefined);
  const ownRoots = coarsestOf(own);
  return {
    element: rule.of,
    rule,
    matched: own,
    roots: ownRoots,
    trail: trailTo(rule, ownRoots) ?? [rule.id],
  };
}

const byForm = (roots: Rule[]): Group[] =>
  forms.map(({ form, name, question }) => ({
    key: form,
    title: name,
    question,
    rules: roots.filter((rule) => rule.shape === form),
  }));

const byElement = (roots: Rule[]): Group[] =>
  elements.map(({ id, name }) => ({ key: id, title: name, rules: roots.filter((rule) => rule.of === id) }));

const NO_TARGET = "";

function byTarget(roots: Rule[]): Group[] {
  const groups = new Map<string, Group>([[NO_TARGET, { key: NO_TARGET, title: "最も粗い規則", rules: [] }]]);
  for (const rule of roots) {
    const target = refinedLinks(rule)[0]?.to ?? NO_TARGET;
    const reference = target === NO_TARGET ? undefined : referenceTo(target);
    const title = `${reference?.kind}「${reference?.title}」を詳しくした規則`;
    const group = groups.get(target) ?? { key: target, title, rules: [] };
    group.rules.push(rule);
    groups.set(target, group);
  }
  return [...groups.values()];
}

/** The coarsest rules of a scope in groups. A facet groups by form, and by element when a form is all that is chosen. */
export function groupsOf(scope: Scope, grouping: Grouping): Group[] {
  const groups = () => {
    if (grouping === "target") return byTarget(scope.roots);
    return scope.form !== undefined && scope.element === undefined ? byElement(scope.roots) : byForm(scope.roots);
  };
  return groups().filter((group) => group.rules.length > 0);
}

export const countOf = (element?: string, form?: Form): number => filter(element, form).length;

export const formName = (form: Form): string => formInfo(form).name;
