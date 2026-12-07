import { describe, expect, it } from "vite-plus/test";
import { type TreeForm, treeForm } from "./tree-form.ts";

describe("treeForm", () => {
  it.each<[number | undefined, number, TreeForm]>([
    [undefined, 320, "spread"],
    [300, 320, "spread"],
    [320, 320, "spread"],
    [321, 320, "indented"],
  ])("lays out a tree %s px wide when spread in %i px as %s", (needed, available, expected) => {
    // WHEN
    const result = treeForm(needed, available);

    // THEN
    expect(result).toBe(expected);
  });
});
