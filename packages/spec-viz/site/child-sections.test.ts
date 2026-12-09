import { describe, expect, it } from "vite-plus/test";
import type { HeadingSection } from "../extract/section-lines.ts";
import { childDocuments, namedSections, shownTwice } from "./child-sections.ts";

const headings = (document: string): HeadingSection[] =>
  document === "a.md"
    ? [
        { id: "a.md#流れ", depth: 2, line: 3 },
        { id: "a.md#例", depth: 3, line: 5 },
        { id: "a.md#構造", depth: 2, line: 9 },
      ]
    : document === "c/b.md"
      ? [{ id: `${document}#規則`, depth: 2, line: 3 }]
      : [];

describe("namedSections", () => {
  it("gives the sections the ids name, of any document, each `##` with its `###`, once each", () => {
    // GIVEN
    const ids = ["a.md#流れ", "a.md#例", "c/b.md#規則"];

    // WHEN
    const result = namedSections(ids, headings);

    // THEN
    expect(result).toEqual({ sections: ["a.md#流れ", "a.md#例", "c/b.md#規則"], errors: [] });
  });

  it("rejects an id that is no `##` or `###` heading of a document of the specification", () => {
    // GIVEN
    const ids = ["a.md#無い", "none.md#規則", "a.md#構造"];

    // WHEN
    const result = namedSections(ids, headings);

    // THEN
    expect(result).toEqual({
      sections: ["a.md#構造"],
      errors: ["a.md#無い is not a section of the specification", "none.md#規則 is not a section of the specification"],
    });
  });
});

describe("shownTwice", () => {
  it("gives the sections a page names that another page names or shows the whole document of", () => {
    // GIVEN
    const shown = [
      { page: "m/a", sections: ["a.md#流れ", "a.md#例"] },
      { page: "m/b", document: "b.md" },
      { page: "m/c", sections: ["a.md#例", "b.md#規則", "a.md#構造"] },
    ];

    // WHEN
    const result = shownTwice(shown);

    // THEN
    expect(result).toEqual([
      { page: "m/c", section: "a.md#例" },
      { page: "m/c", section: "b.md#規則" },
    ]);
  });

  it("gives nothing when no two pages show a section", () => {
    // GIVEN
    const shown = [
      { page: "m/a", sections: ["a.md#流れ"] },
      { page: "m/b", document: "b.md" },
    ];

    // WHEN
    const result = shownTwice(shown);

    // THEN
    expect(result).toEqual([]);
  });
});

describe("childDocuments", () => {
  it.each([
    [{ document: "a.md" }, ["a.md"]],
    [{ sections: ["a.md#流れ", "b.md#規則", "a.md#例"] }, ["a.md", "b.md"]],
    [{ tables: ["c.md#構造"] }, ["c.md"]],
    [{}, []],
  ])("gives the documents %j reads", (child, documents) => {
    // WHEN
    // THEN
    expect(childDocuments(child)).toEqual(documents);
  });
});
