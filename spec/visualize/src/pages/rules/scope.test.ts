import { describe, expect, it } from "vite-plus/test";
import { forms } from "./forms";
import { trailTo } from "./hierarchy";
import { elements, rules } from "./model";
import { countOf, groupsOf, scopeOf } from "./scope";

const scopeIn = (query: string) => scopeOf(new URLSearchParams(query));

describe("scopeOf", () => {
  it("matches no rule for an element of the model that has no rules", () => {
    // GIVEN
    const query = "element=purge";

    // WHEN
    const scope = scopeIn(query);

    // THEN: the element stays named, so that the page can say it has no rules
    expect(scope.element).toBe("purge");
    expect(scope.matched).toEqual([]);
    expect(scope.roots).toEqual([]);
  });

  it("ignores an element the model does not have", () => {
    // GIVEN
    const query = "element=no-such";

    // WHEN
    const scope = scopeIn(query);

    // THEN
    expect(scope.element).toBeUndefined();
    expect(scope.matched.length).toBe(rules.length);
  });

  it("filters by the element and the form", () => {
    // GIVEN
    const query = "element=btree.node&form=formula";

    // WHEN
    const scope = scopeIn(query);

    // THEN
    expect(scope.matched.length).toBeGreaterThan(0);
    expect(scope.matched.every((rule) => rule.of === "btree.node" && rule.shape === "formula")).toBe(true);
  });

  it("ignores values the model does not have", () => {
    // GIVEN
    const query = "element=nothing&form=nothing&rule=nothing";

    // WHEN
    const scope = scopeIn(query);

    // THEN
    expect(scope.matched).toHaveLength(rules.length);
    expect(scope.trail).toEqual([]);
  });

  it("falls back to the element of the rule when the filters leave the rule out", () => {
    // GIVEN
    const query = "element=btree.node&form=formula&rule=key-compare";

    // WHEN
    const scope = scopeIn(query);

    // THEN
    expect(scope.element).toBe("btree.record");
    expect(scope.form).toBeUndefined();
    expect(scope.trail).toEqual(["key-compare"]);
  });

  it("keeps the list of all the rules when one of them is opened", () => {
    // GIVEN
    const query = "all=1&rule=latch-order";

    // WHEN
    const scope = scopeIn(query);

    // THEN
    expect(scope.element).toBeUndefined();
    expect(scope.matched).toHaveLength(rules.length);
    expect(scope.trail.at(-1)).toBe("latch-order");
  });

  it("ignores a name that every object has", () => {
    // GIVEN
    const query = "element=constructor";

    // WHEN
    const scope = scopeIn(query);

    // THEN
    expect(scope.element).toBeUndefined();
  });

  it("opens every rule named alone from a rule that is listed", () => {
    // GIVEN
    const ids = rules.map((rule) => rule.id);

    // WHEN
    const missing = ids.filter((id) => {
      const { roots, trail } = scopeIn(`rule=${id}`);
      return trail.at(-1) !== id || !roots.some((root) => root.id === trail[0]);
    });

    // THEN
    expect(missing).toEqual([]);
  });

  it("leaves every matched rule reachable from the listed ones under any filter", () => {
    // GIVEN
    const elementParams = [undefined, ...elements.map(({ id }) => id)];
    const formParams = [undefined, ...forms.map(({ form }) => form)];
    const queries = elementParams.flatMap((element) =>
      formParams.map((form) => `element=${element ?? ""}&form=${form ?? ""}`),
    );

    // WHEN
    const unreachable = queries.flatMap((query) => {
      const { matched, roots } = scopeIn(query);
      return matched.filter((rule) => trailTo(rule, roots) === undefined);
    });

    // THEN
    expect(unreachable).toEqual([]);
  });
});

describe("groupsOf", () => {
  it("groups by form when an element is chosen", () => {
    // GIVEN
    const scope = scopeIn("element=btree.record");

    // WHEN
    const groups = groupsOf(scope, "facet");

    // THEN
    expect(groups.map((group) => group.key)).toEqual(forms.map(({ form }) => form));
  });

  it("groups by element when only a form is chosen", () => {
    // GIVEN
    const scope = scopeIn("form=decision-table");

    // WHEN
    const groups = groupsOf(scope, "facet");

    // THEN
    expect(groups.map((group) => group.title)).toContain("ノード");
  });

  it("puts each listed rule in exactly one group", () => {
    // GIVEN
    const scope = scopeIn("");

    // WHEN
    const sizes = (["facet", "target"] as const).map((grouping) =>
      groupsOf(scope, grouping).reduce((sum, group) => sum + group.rules.length, 0),
    );

    // THEN
    expect(sizes).toEqual([scope.roots.length, scope.roots.length]);
  });
});

describe("countOf", () => {
  it("counts every rule in one cell of elements and forms", () => {
    // GIVEN
    const cells = elements.flatMap(({ id }) => forms.map(({ form }) => ({ id, form })));

    // WHEN
    const sum = cells.reduce((total, { id, form }) => total + countOf(id, form), 0);

    // THEN
    expect(sum).toBe(rules.length);
  });
});
