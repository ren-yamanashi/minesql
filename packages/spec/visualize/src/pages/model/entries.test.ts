import { describe, expect, it } from "vite-plus/test";
import { btreeModel } from "../../model/model";
import { entries, entryOf, groupsOf } from "./entries";

describe("entries", () => {
  it("has every item of every collection, and not the module itself", () => {
    // GIVEN
    const { module: _module, ...collections } = btreeModel;

    // WHEN
    const keys = entries.map(({ key }) => key);

    // THEN
    const expected = Object.entries(collections).flatMap(([name, items]) =>
      Object.keys(items).map((id) => `${name}.${id}`),
    );
    expect(keys).toEqual(expected);
  });

  it.each([
    ["terms.reorganize", "再編成"],
    ["relations.index-root", "インデックス → ノード: ルートノードを持つ"],
    ["rationales.clustered-is-table", "主キーで探すと行に直接届く"],
  ])("names %s by what it says", (key, expected) => {
    // WHEN
    const name = entryOf(key)?.name;

    // THEN
    expect(name).toBe(expected);
  });
});

describe("groupsOf", () => {
  it("has every entry without a query", () => {
    // WHEN
    const found = groupsOf("").flatMap((group) => group.entries);

    // THEN
    expect(found).toHaveLength(entries.length);
  });

  it("finds an item by its id and by a word in it, whatever the width of the letters", () => {
    // GIVEN
    const queries = ["reorganize", "ＲＥＯＲＧＡＮＩＺＥ", "詰め直すこと"];

    // WHEN
    const found = queries.map((query) => groupsOf(query).flatMap((group) => group.entries.map(({ key }) => key)));

    // THEN
    for (const keys of found) expect(keys).toContain("terms.reorganize");
  });

  it("finds nothing for a word that no item has", () => {
    // WHEN
    const found = groupsOf("そんな語は無い");

    // THEN
    expect(found).toEqual([]);
  });
});
