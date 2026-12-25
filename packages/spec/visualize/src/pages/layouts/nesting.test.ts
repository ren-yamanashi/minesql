import { describe, expect, it } from "vite-plus/test";
import { layoutModel } from "./layout-model";
import { mapOf } from "./map";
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
        ["page", "infimum", "レコードヘッダー", undefined, "record-header"],
        ["page", "supremum", "レコードヘッダー", undefined, "record-header"],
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

describe("mapOf", () => {
  it("has every layout once, inside the width of its parent", () => {
    // GIVEN
    const ids = Object.keys(layoutModel.layouts);

    // WHEN
    const nodes = mapOf(layoutModel, nestings, holdings);

    // THEN
    expect(nodes.map((node) => node.id).sort()).toEqual(ids.sort());
    for (const node of nodes) {
      const parent = nodes.find((candidate) => candidate.id === node.parent);
      if (parent === undefined) continue;
      expect(node.depth).toBe(parent.depth + 1);
      expect(node.left).toBeGreaterThanOrEqual(parent.left - 1e-9);
      expect(node.left + node.width).toBeLessThanOrEqual(parent.left + parent.width + 1e-9);
    }
  });
});
