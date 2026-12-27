import { describe, expect, it } from "vite-plus/test";
import { childrenOf, coarsestOf, parentsOf, trailTo } from "./hierarchy";
import { ruleById, rules, type Rule } from "./model";

const ruleOf = (id: string): Rule => ruleById.get(id) as Rule;
const idsOf = (list: Rule[]): string[] => list.map((rule) => rule.id);

describe("parentsOf", () => {
  it("names the rules a rule as a whole details", () => {
    // GIVEN
    const rule = ruleOf("add-same-record");

    // WHEN
    const parents = parentsOf(rule);

    // THEN
    expect(idsOf(parents)).toEqual(["add-lower-end", "add-upper-end"]);
  });

  it("leaves out the rules that only a part of the rule details", () => {
    // GIVEN
    const rule = ruleOf("slot-owned-count");

    // WHEN
    const parents = parentsOf(rule);

    // THEN
    expect(parents).toEqual([]);
  });
});

describe("childrenOf", () => {
  it("names the rules that detail the rule", () => {
    // GIVEN
    const rule = ruleOf("next-offset");

    // WHEN
    const children = childrenOf(rule);

    // THEN
    expect(idsOf(children)).toEqual(["next-offset-write", "next-offset-read"]);
  });
});

describe("coarsestOf", () => {
  it("keeps a rule whose parent is outside the set", () => {
    // GIVEN
    const scope = [ruleOf("insert-equal-key-delete-marked"), ruleOf("insert-equal-key-secondary")];

    // WHEN
    const roots = coarsestOf(scope);

    // THEN
    expect(idsOf(roots)).toEqual(["insert-equal-key-delete-marked"]);
  });
});

describe("trailTo", () => {
  it("lists the rules from a root down to the rule", () => {
    // GIVEN
    const rule = ruleOf("insert-equal-key-secondary");

    // WHEN
    const trail = trailTo(rule, coarsestOf(rules));

    // THEN
    expect(trail).toEqual(["insert-equal-key", "insert-equal-key-delete-marked", "insert-equal-key-secondary"]);
  });

  it("reaches every rule from the coarsest rules", () => {
    // GIVEN
    const roots = coarsestOf(rules);

    // WHEN
    const unreachable = rules.filter((rule) => trailTo(rule, roots) === undefined);

    // THEN
    expect(idsOf(unreachable)).toEqual([]);
  });
});
