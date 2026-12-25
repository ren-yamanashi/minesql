import { describe, expect, it } from "vite-plus/test";
import { ruleById, rules, type Rule } from "./model";
import { refinedBy, referenceTo, usedBy, usersOf } from "./references";

const ruleOf = (id: string): Rule => ruleById.get(id) as Rule;

describe("referenceTo", () => {
  it("names the step of a flow by its text", () => {
    // GIVEN
    const to = "flows.delete";

    // WHEN
    const reference = referenceTo(to, "steps.mark-clustered");

    // THEN
    expect(reference?.kind).toBe("流れ");
    expect(reference?.title).toContain("クラスタ化インデックスのレコードに削除マークを立てる");
    expect(reference?.href).toBe("#/flows?flow=delete&step=mark-clustered");
  });

  it("links an element with no rules to the structure page", () => {
    // GIVEN
    const to = "elements.purge";

    // WHEN
    const reference = referenceTo(to);

    // THEN
    expect(reference?.href).toBe("#/structure?view=around&element=purge");
  });

  it("returns undefined for an item the model does not have", () => {
    // GIVEN
    const to = "rules.nothing";

    // WHEN
    const reference = referenceTo(to);

    // THEN
    expect(reference).toBeUndefined();
  });
});

describe("refinedBy", () => {
  it("notes the part of the rule that the link starts from", () => {
    // GIVEN
    const rule = ruleOf("slot-owned-count");

    // WHEN
    const notes = refinedBy(rule).map((reference) => reference.note);

    // THEN
    expect(notes).toEqual(["この規則の「例外 1」", "この規則の「例外 1」"]);
  });
});

describe("usersOf", () => {
  it("names the rationales that use the rule", () => {
    // GIVEN
    const rule = ruleOf("root-page-fixed");

    // WHEN
    const users = usersOf(rule);

    // THEN
    expect(users.map((reference) => reference.href)).toContain("#/rationales?rationale=root-fixed");
  });

  it("covers every link from one rule to another that is not a refinement", () => {
    // GIVEN
    const pairs = rules.flatMap((rule) => (rule.links ?? []).map((link) => ({ rule, link })));
    const uses = pairs.filter(({ link }) => link.to.startsWith("rules.") && link.as !== "refines");

    // WHEN
    const missing = uses.filter(({ rule, link }) => {
      const users = usersOf(ruleOf(link.to.slice("rules.".length)));
      return (
        !users.some((reference) => reference.href === `#/rules?element=${rule.of}&rule=${rule.id}`) ||
        usedBy(rule).length === 0
      );
    });

    // THEN
    expect(missing).toEqual([]);
  });
});
