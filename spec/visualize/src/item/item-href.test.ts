import { describe, expect, it } from "vite-plus/test";
import { btreeModel } from "../model/model";
import { itemHref, splitTarget } from "./item-href";

const linked = ["elements", "rules", "layouts", "terms"] as const;

const outsideItems = Object.entries(btreeModel.elements).flatMap(([id, { boundary }]) =>
  boundary ? [`elements.${id}`] : [],
);
const isOutside = (to: string): boolean => outsideItems.includes(to);

describe("splitTarget", () => {
  it("項目の名前を、種類と id に分ける", () => {
    // GIVEN: an id that has dots in it
    const to = "elements.btree.node";

    // WHEN
    const target = splitTarget(to);

    // THEN: only the first dot divides
    expect(target).toEqual({ kind: "elements", id: "btree.node" });
  });
});

describe("itemHref", () => {
  it.each([
    ["rules.merge-threshold", undefined, "#/rules?element=btree.node&rule=merge-threshold"],
    ["rules.merge-threshold", "cases.1", "#/rules?element=btree.node&rule=merge-threshold"],
    ["layouts.page", undefined, "#/layouts?layout=page"],
    [
      "layouts.page-header",
      "fields.スロット数",
      `#/layouts?layout=page-header&field=${encodeURIComponent("スロット数")}`,
    ],
    ["terms.owner", undefined, "#/terms?term=owner"],
  ])("%s (%s) は %s を指す", (to, part, expected) => {
    // GIVEN: an item of the model, and a part of it

    // WHEN
    const url = itemHref(to, part);

    // THEN
    expect(url).toBe(expected);
  });

  it("モデルに無い欄を名指す part は、項目までの URL にする", () => {
    // GIVEN: a part that names no field

    // WHEN
    const url = itemHref("layouts.page-header", "fields.no-such");

    // THEN
    expect(url).toBe("#/layouts?layout=page-header");
  });

  it.each([
    ["btree.node", "#/rules?element=btree.node"],
    ["btree.persistentCursor.savedPosition", "#/rules?element=btree.persistentCursor"],
  ])("構成要素 %s は、自分の規則、無ければそれを持つ構成要素の規則を指す", (id, expected) => {
    // GIVEN: an element with rules, and an element without rules inside one with rules

    // WHEN
    const url = itemHref(`elements.${id}`);

    // THEN
    expect(url).toBe(expected);
  });

  it("リンクできる種類の項目には、B+Tree の外のものを除いて URL がある", () => {
    // GIVEN: every item of the collections that a page shows, without the elements outside
    const names = linked
      .flatMap((kind) => Object.keys(btreeModel[kind]).map((id) => `${kind}.${id}`))
      .filter((to) => !isOutside(to));

    // WHEN
    const missing = names.filter((to) => itemHref(to) === undefined);

    // THEN
    expect(missing).toEqual([]);
  });

  it("責務、流れ、関係、B+Tree の外のものへの名指しを除く、モデルの全ての名指しに URL がある", () => {
    // GIVEN: every link of the model, with the part it names
    const links: { to: string; part?: string }[] = [];
    const collect = (value: unknown): void => {
      if (Array.isArray(value)) return value.forEach(collect);
      if (typeof value !== "object" || value === null) return;
      const body = value as Record<string, unknown>;
      if (typeof body.to === "string" && typeof body.as === "string") links.push(body as { to: string });
      Object.values(body).forEach(collect);
    };
    collect(btreeModel);

    // WHEN
    const missing = links.filter(
      ({ to, part }) =>
        !["responsibilities", "flows", "relations"].includes(splitTarget(to).kind) &&
        !isOutside(to) &&
        itemHref(to, part) === undefined,
    );

    // THEN
    expect(links.length).toBeGreaterThan(0);
    expect(missing).toEqual([]);
  });

  it("行き先のページが無い種類と、モデルに無い項目は URL を持たない", () => {
    // GIVEN: collections that no page shows item by item, and an id the model lacks
    const names = [
      "responsibilities.scan",
      "references.refman-index-types",
      "excluded.mysql-only",
      "rationales.two-modes",
      "elements.purge",
      "relations.node-records",
      "flows.insert",
      "rules.no-such",
      "no-such",
    ];

    // WHEN
    const urls = names.map((to) => itemHref(to));

    // THEN
    expect(urls).toEqual(names.map(() => undefined));
  });
});
