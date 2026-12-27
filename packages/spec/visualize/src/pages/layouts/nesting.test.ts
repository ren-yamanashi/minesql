import { describe, expect, it } from "vite-plus/test";
import { layoutModel } from "./layout-model";
import { acrossBase, holdingsOf, nestingsOf } from "./nesting";

const nestings = nestingsOf(layoutModel);
const holdings = holdingsOf(layoutModel, nestings);

describe("nestingsOf", () => {
  it("finds the layouts of the inside of a field, of a part of a field, and of one case of a rule about a field", () => {
    // GIVEN: the model of the B+Tree

    // WHEN
    const found = nestingsOf(layoutModel).map(({ host, field, part, via, child }) => [host, field, part, via, child]);

    // THEN
    expect(found).toHaveLength(5);
    expect(found).toEqual(
      expect.arrayContaining([
        ["page", "ページヘッダー", undefined, undefined, "page-header"],
        ["page", "下端レコード", "レコードヘッダー", undefined, "record-header"],
        ["page", "上端レコード", "レコードヘッダー", undefined, "record-header"],
        ["before-origin", "レコードヘッダー", undefined, undefined, "record-header"],
        ["before-origin", "長さの配列", undefined, "length-entry", "length-two-bytes"],
      ]),
    );
  });
});

describe("holdingsOf", () => {
  it("puts the layouts of an element under those of the element that has it", () => {
    // GIVEN: the model of the B+Tree

    // WHEN
    const found = holdings.map(({ host, child }) => [host, child]);

    // THEN
    expect(found.sort()).toEqual([
      ["page", "before-origin"],
      ["page", "clustered-record"],
      ["page", "secondary-record"],
    ]);
  });
});

describe("acrossBase", () => {
  it("finds the layouts that go the other way from the same base", () => {
    // GIVEN
    const id = "before-origin";

    // WHEN
    const across = acrossBase(layoutModel, id, nestings);

    // THEN
    expect(across.sort()).toEqual(["clustered-record", "secondary-record"]);
  });
});
