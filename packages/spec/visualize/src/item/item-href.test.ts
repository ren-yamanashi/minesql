import { describe, expect, it } from "vite-plus/test";
import { btreeModel } from "../model/model";
import { flowHref, itemHref, splitTarget } from "./item-href";

const linked = ["elements", "relations", "rules", "flows", "layouts", "terms"] as const;

const outside = Object.entries(btreeModel.elements).flatMap(([id, { boundary }]) => (boundary ? [id] : []));
const outsideItems = [
  ...outside.map((id) => `elements.${id}`),
  ...Object.entries(btreeModel.relations).flatMap(([id, { from }]) =>
    outside.includes(from) ? [`relations.${id}`] : [],
  ),
];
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

describe("flowHref", () => {
  it("流れと、段を名指したときはその段を指す", () => {
    // GIVEN: a flow and a step of it

    // WHEN
    const urls = [flowHref("insert"), flowHref("insert", "split")];

    // THEN: the same URLs as a link of the model to the flow gets
    expect(urls).toEqual([itemHref("flows.insert"), itemHref("flows.insert", "steps.split")]);
    expect(urls).toEqual(["#/flows?flow=insert", "#/flows?flow=insert&step=split"]);
  });
});

describe("itemHref", () => {
  it.each([
    ["flows.insert", undefined, "#/flows?flow=insert"],
    ["flows.insert", "steps.split", "#/flows?flow=insert&step=split"],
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

  it("モデルに無い段や欄を名指す part は、項目までの URL にする", () => {
    // GIVEN: parts that name no step and no field

    // WHEN
    const urls = [itemHref("flows.insert", "steps.no-such"), itemHref("layouts.page-header", "fields.no-such")];

    // THEN
    expect(urls).toEqual(["#/flows?flow=insert", "#/layouts?layout=page-header"]);
  });

  it.each([
    ["btree.node", "#/rules?element=btree.node"],
    ["btree.persistentCursor.savedPosition", "#/structure?view=inside&element=btree.persistentCursor.savedPosition"],
  ])("構成要素 %s は、規則があれば規則のページ、無ければその構成要素がある図を指す", (id, expected) => {
    // GIVEN: an element with rules, and an element without rules drawn inside the frame of its parent

    // WHEN
    const url = itemHref(`elements.${id}`);

    // THEN
    expect(url).toBe(expected);
  });

  it.each([
    ["node-records", "#/structure?view=inside&element=btree.node"],
    ["page-header-slots", "#/structure?view=node&element=btree.node.pageHeader"],
  ])("関係 %s は、その線がある図を、端の構成要素を選んだ状態で指す", (id, expected) => {
    // GIVEN: relations inside the module, and inside a node

    // WHEN
    const url = itemHref(`relations.${id}`);

    // THEN
    expect(url).toBe(expected);
  });

  it("リンクできる種類の項目には、B+Tree の外のものを除いて URL がある", () => {
    // GIVEN: every item of the collections that a page shows, without the elements outside and the relations from them
    const names = linked
      .flatMap((kind) => Object.keys(btreeModel[kind]).map((id) => `${kind}.${id}`))
      .filter((to) => !isOutside(to));

    // WHEN
    const missing = names.filter((to) => itemHref(to) === undefined);

    // THEN
    expect(missing).toEqual([]);
  });

  it("責務と B+Tree の外のものへの名指しを除く、モデルの全ての名指しに URL がある", () => {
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
      ({ to, part }) => !to.startsWith("responsibilities.") && !isOutside(to) && itemHref(to, part) === undefined,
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
      "relations.purge-cursor",
      "flows.no-such",
      "no-such",
    ];

    // WHEN
    const urls = names.map((to) => itemHref(to));

    // THEN
    expect(urls).toEqual(names.map(() => undefined));
  });
});
