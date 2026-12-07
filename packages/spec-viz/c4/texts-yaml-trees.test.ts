import { describe, expect, it } from "vite-plus/test";
import { treeTexts } from "./texts-yaml-trees.ts";

describe("treeTexts", () => {
  it("reads the title of each tree and the words of the items each node is described by", () => {
    // GIVEN: input(unknown)
    const value = {
      "prepare/expression.md": { title: "式の解決" },
      "executor/iterators.md": { title: "", described: { TS: ["イテレータは", "全件走査は"] } },
    };

    // WHEN
    const result = treeTexts(value, "t trees");

    // THEN
    expect(result).toEqual({
      "prepare/expression.md": { title: "式の解決" },
      "executor/iterators.md": { title: "", described: { TS: ["イテレータは", "全件走査は"] } },
    });
  });

  it.each([
    ["no title", { "a.md": {} }, "t trees a.md title: not a string"],
    ["an unknown key", { "a.md": { title: "", tags: {} } }, "t trees a.md: unknown keys tags"],
    ["described that is not a mapping", { "a.md": { title: "", described: [] } }, "described: not a mapping"],
    ["a node described by no words", { "a.md": { title: "", described: { x: [] } } }, "described x: an empty list"],
  ])("throws for %s", (_, value, expected) => {
    // WHEN
    const result = () => treeTexts(value, "t trees");

    // THEN
    expect(result).toThrow(expected);
  });
});
