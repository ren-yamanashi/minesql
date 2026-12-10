import { describe, expect, it } from "vite-plus/test";
import type { SectionPart } from "../extract/section-parts.ts";
import { noteTree } from "./note-tree.ts";

const item = (text: string, depth = 0): SectionPart => ({ kind: "item", text, ...(depth > 0 ? { depth } : {}) });
const [a, b, c, d, p] = [item("a"), item("b", 1), item("c", 2), item("d"), { kind: "paragraph", text: "p" } as const];
const [e, f] = [item("e"), item("f", 1)];
const sections = [
  [a, b, c, d, p],
  [e, f],
];
const leaf = (text: string) => ({ text, children: [] });

describe("noteTree", () => {
  it("puts a nested item under its parent when the parent is before it, though its parent's parent is too", () => {
    // WHEN
    const result = noteTree([a, b, c], sections);

    // THEN
    expect(result).toEqual([{ text: "a", children: [{ text: "b", children: [leaf("c")] }] }]);
  });

  it("puts a nested item under its parent's parent when only the parent's parent is before it", () => {
    // WHEN
    const result = noteTree([a, d, c], sections);

    // THEN
    expect(result).toEqual([{ text: "a", children: [leaf("c")] }, leaf("d")]);
  });

  it("puts a nested item at the top when none of the items it is nested in is before it, though a less deep item and a paragraph are", () => {
    // WHEN
    const result = noteTree([d, p, c], sections);

    // THEN
    expect(result).toEqual([leaf("d"), leaf("p"), leaf("c")]);
  });

  it("puts a nested item at the top when the item before it is of another section", () => {
    // WHEN
    const result = noteTree([e, b, f], sections);

    // THEN
    expect(result).toEqual([{ text: "e", children: [leaf("f")] }, leaf("b")]);
  });
});
