import { describe, expect, it } from "vite-plus/test";
import { groupByKind, itemRef, kindNames, parseTo, refsOfLinks } from "./item-ref";
import { btreeItems, type ItemKind } from "./items";

describe("parseTo", () => {
  it("splits the kind from an id that has dots", () => {
    // GIVEN
    const to = "elements.btree.node";

    // WHEN
    const parsed = parseTo(to);

    // THEN
    expect(parsed).toEqual({ kind: "elements", id: "btree.node" });
  });

  it("refuses a kind the model does not have", () => {
    // GIVEN
    const to = "pages.root";

    // WHEN
    const parse = () => parseTo(to);

    // THEN
    expect(parse).toThrow("unknown kind of item: pages.root");
  });
});

describe("itemRef", () => {
  it.each<[ItemKind, string, string]>([
    ["flows", "insert", "#/flows?flow=insert"],
    ["rules", "merge-threshold", "#/rules?element=btree.node&rule=merge-threshold"],
    ["layouts", "page", "#/layouts?layout=page"],
    ["terms", "owner", "#/terms?term=owner"],
    ["responsibilities", "scan", "#/overview?responsibility=scan"],
    ["rationales", "two-modes", "#/rationales?rationale=two-modes"],
  ])("links %s.%s to its page", (kind, id, expected) => {
    // GIVEN
    const items = btreeItems;

    // WHEN
    const ref = itemRef(items, kind, id);

    // THEN
    expect(ref.href).toBe(expected);
  });

  it("gives every item of the model a label", () => {
    // GIVEN
    const kinds = Object.keys(kindNames) as ItemKind[];

    // WHEN
    const refs = kinds.flatMap((kind) => Object.keys(btreeItems[kind]).map((id) => itemRef(btreeItems, kind, id)));

    // THEN
    expect(refs.filter((ref) => ref.label === "" || ref.label.includes("undefined"))).toEqual([]);
  });

  it("refuses an item the model does not have", () => {
    // GIVEN
    const id = "none";

    // WHEN
    const make = () => itemRef(btreeItems, "terms", id);

    // THEN
    expect(make).toThrow("unknown item: terms.none");
  });
});

describe("refsOfLinks", () => {
  it("joins the links to one item, with its named parts and without the positions", () => {
    // GIVEN
    const links = [
      { to: "elements.btree.node", as: "uses" },
      { to: "elements.btree.node", part: "kinds.リーフノード", as: "uses" },
      { to: "elements.btree.node", part: "cases.1", as: "uses" },
    ];

    // WHEN
    const refs = refsOfLinks(btreeItems, links);

    // THEN
    expect(refs.map((ref) => [ref.id, ref.parts])).toEqual([["btree.node", ["リーフノード"]]]);
  });
});

describe("groupByKind", () => {
  it("leaves out the kinds with no item", () => {
    // GIVEN
    const refs = [itemRef(btreeItems, "terms", "owner"), itemRef(btreeItems, "flows", "insert")];

    // WHEN
    const groups = groupByKind(refs);

    // THEN
    expect(groups.map((group) => group.name)).toEqual(["流れ", "語"]);
  });
});
