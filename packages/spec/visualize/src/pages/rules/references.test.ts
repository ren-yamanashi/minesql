import { describe, expect, it } from "vite-plus/test";
import { btreeModel } from "../../model/model";
import { titleOf } from "./headline";
import { refinedLinks } from "./hierarchy";
import { ruleById, rules, toList, type Link, type Rule } from "./model";
import { refKindName, refinedBy, refinersOf, referenceTo, usedBy, usersOf } from "./references";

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
    const to = "elements.btree.persistentCursor.savedPosition";

    // WHEN
    const reference = referenceTo(to);

    // THEN
    expect(reference?.href).toBe("#/structure?view=inside&element=btree.persistentCursor.savedPosition");
  });

  it("names an element outside the module without a link", () => {
    // GIVEN
    const to = "elements.purge";

    // WHEN
    const reference = referenceTo(to);

    // THEN
    expect(reference?.title).toBe("パージ");
    expect(reference?.href).toBeUndefined();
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
    expect(notes).toEqual(["この規則の「例外 1」", "この規則の「例外 1」", "この規則の「例外 2」"]);
  });
});

describe("refinersOf", () => {
  it("names a flow that details a part of the rule, with the part", () => {
    // GIVEN
    const rule = ruleOf("insert-to-right-sibling");

    // WHEN
    const refiners = refinersOf(rule);

    // THEN
    expect(refiners.map(({ kind, href, note }) => ({ kind, href, note }))).toEqual([
      { kind: "流れ", href: "#/flows?flow=node-insert", note: "この規則の「起きること」" },
    ]);
  });

  it("names a layout that details the rule", () => {
    // GIVEN
    const rule = ruleOf("length-entry");

    // WHEN
    const refiners = refinersOf(rule);

    // THEN
    expect(refiners.map(({ kind, href }) => ({ kind, href }))).toEqual([
      { kind: "配置", href: "#/layouts?layout=length-two-bytes" },
    ]);
  });

  it("names a rule that details the rule with one of its parts, with the part", () => {
    // GIVEN
    const rule = ruleOf("slot-split");

    // WHEN
    const refiners = refinersOf(rule);

    // THEN
    expect(refiners.map(({ kind, href }) => ({ kind, href }))).toEqual([
      { kind: "規則", href: "#/rules?element=btree.node.pageDirectory.slot&rule=slot-owned-count" },
    ]);
    expect(refiners[0].title).toMatch(/\(例外 1\)$/);
  });

  it("leaves the rules that detail the rule as a whole to the hierarchy", () => {
    // GIVEN
    const whole = rules.flatMap((rule) =>
      refinedLinks(rule)
        .filter((link) => link.to.startsWith("rules."))
        .map((link) => ({ rule, parent: ruleOf(link.to.slice("rules.".length)) })),
    );

    // WHEN
    const repeated = whole.filter(({ rule, parent }) =>
      refinersOf(parent).some((reference) => reference.title === titleOf(rule)),
    );

    // THEN
    expect(repeated).toEqual([]);
  });

  it("covers every refinement of a rule that the hierarchy does not list", () => {
    // GIVEN
    const sections = btreeModel as unknown as Record<string, Record<string, { links?: Link | Link[] }>>;
    const named = Object.entries(sections).flatMap(([section, items]) =>
      Object.entries(items).flatMap(([key, item]) =>
        toList(item.links)
          .filter((link) => link.as === "refines" && link.to.startsWith("rules."))
          .filter((link) => section !== "rules" || link.from !== undefined)
          .map((link) => ({ from: `${section}.${key}`, rule: ruleOf(link.to.slice("rules.".length)) })),
      ),
    );

    // WHEN
    const missing = named.filter(
      ({ from, rule }) => !refinersOf(rule).some((reference) => reference.href === referenceTo(from)?.href),
    );

    // THEN
    expect(named.length).toBeGreaterThan(0);
    expect(missing.map(({ from, rule }) => `${from} -> ${rule.id}`)).toEqual([]);
  });
});

describe("refKindName", () => {
  it("has a word for every kind of the refs of the rules", () => {
    // GIVEN
    const kinds = rules.flatMap((rule) => (rule.refs ?? []).map((ref) => ref.kind));

    // WHEN
    const unnamed = kinds.filter((kind) => refKindName(kind) === kind);

    // THEN
    expect(kinds.length).toBeGreaterThan(0);
    expect(unnamed).toEqual([]);
  });

  it("names a record of a decision", () => {
    // GIVEN
    const kind = "sdr";

    // WHEN
    const name = refKindName(kind);

    // THEN
    expect(name).toBe("決定の記録");
  });
});

describe("usersOf", () => {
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
