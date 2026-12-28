import { describe, expect, it } from "vite-plus/test";
import { BTREE, inModule, models } from "../../model/model";
import { addressOf, entries, entryOf, groupsOf } from "./entries";

describe("entries", () => {
  it("has every item of every collection of every module, and not the modules themselves", () => {
    // GIVEN
    const expected = Object.entries(models).flatMap(([module, { module: _module, ...collections }]) =>
      Object.entries(collections).flatMap(([name, items]) =>
        Object.keys(items).map((id) => inModule(module, `${name}.${id}`)),
      ),
    );

    // WHEN
    const addresses = entries.map(addressOf);

    // THEN
    expect(addresses).toEqual(expected);
  });

  it.each([
    ["terms.reorganize", "再編成"],
    ["relations.index-root", "インデックス → ノード: ルートノードを持つ"],
    ["rationales.clustered-is-table", "主キーで探すと行に直接届く"],
  ])("names %s by what it says", (key, expected) => {
    // WHEN
    const name = entryOf(inModule(BTREE, key))?.name;

    // THEN
    expect(name).toBe(expected);
  });
});

describe("groupsOf", () => {
  it("has every entry of the module without a query, and none of another module", () => {
    // WHEN
    const found = groupsOf(BTREE, "").flatMap((group) => group.entries);

    // THEN
    expect(found).toEqual(entries.filter(({ module }) => module === BTREE));
  });

  it("finds an item by its id and by a word in it, whatever the width of the letters", () => {
    // GIVEN
    const queries = ["reorganize", "ＲＥＯＲＧＡＮＩＺＥ", "詰め直すこと"];

    // WHEN
    const found = queries.map((query) =>
      groupsOf(BTREE, query).flatMap((group) => group.entries.map(({ key }) => key)),
    );

    // THEN
    for (const keys of found) expect(keys).toContain("terms.reorganize");
  });

  it("finds nothing for a word that no item has", () => {
    // WHEN
    const found = groupsOf(BTREE, "そんな語は無い");

    // THEN
    expect(found).toEqual([]);
  });
});
