import { describe, expect, it } from "vite-plus/test";
import { coverageSections } from "../extract/coverage-sections.ts";
import { sectionReferences } from "./references.ts";

const sectionOf = (lines: string[]) => {
  const section = coverageSections(["## 参考資料", "", ...lines].join("\n"), "m/a.md").sections[0];
  if (!section) throw new Error("no section");
  return section;
};

describe("sectionReferences", () => {
  it("takes the list of links with the lines nested under them as the specification writes it", () => {
    // GIVEN
    const section = sectionOf(["- [WL#1: A](https://example.com/1)", "  - 設計文書", "- [B](https://example.com/2)"]);

    // WHEN
    const result = sectionReferences(section, "コネクションハンドラー");

    // THEN
    expect(result).toEqual({
      references: { id: "m/a.md#参考資料", document: "コネクションハンドラー", nodes: section.nodes },
    });
  });

  it("lists a paragraph and an item that does not start with a link", () => {
    // GIVEN
    const section = sectionOf(["前置き", "", "- [A](https://example.com/1)", "- 説明だけ"]);

    // WHEN
    const result = sectionReferences(section, "題");

    // THEN
    expect(result).toEqual({ errors: ["a paragraph is not a bullet list of links", "item 2 is not a link"] });
  });
});
