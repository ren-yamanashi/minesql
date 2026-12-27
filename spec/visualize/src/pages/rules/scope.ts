import { btreeModel } from "../../model/model";
import { forms } from "./forms";
import { coarsestOf, trailTo } from "./hierarchy";
import { elements, ruleById, rules, type Form, type Rule } from "./model";

export type Scope = {
  element?: string;
  form?: Form;
  rule?: Rule;
  matched: Rule[];
  roots: Rule[];
  /** The rules to open, from a root down to the named rule. */
  trail: string[];
};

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
  if (element === undefined && rule === undefined && Object.hasOwn(btreeModel.elements, named))
    return { element: named, form, matched: [], roots: [], trail: [] };
  const matched = filter(element, form);
  const roots = coarsestOf(matched);
  if (rule === undefined) return { element, form, matched, roots, trail: [] };

  const isList = element !== undefined || form !== undefined || params.has("all");
  const trail = isList ? trailTo(rule, roots) : undefined;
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

/** The coarsest rules of a scope in groups: by form, and by element when a form is all that is chosen. */
export function groupsOf({ element, form, roots }: Scope): Group[] {
  const groups = form !== undefined && element === undefined ? byElement(roots) : byForm(roots);
  return groups.filter((group) => group.rules.length > 0);
}

export const countOf = (element?: string, form?: Form): number => filter(element, form).length;
