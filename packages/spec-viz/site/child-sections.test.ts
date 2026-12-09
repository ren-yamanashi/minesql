import { describe, expect, it } from "vite-plus/test";
import type { HeadingSection } from "../extract/section-lines.ts";
import type { ModuleSpec } from "../extract/types.ts";
import { childDocuments, namedSections, sharedSectionErrors, shownTwice } from "./child-sections.ts";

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

  it("names a heading of any depth with the sections under it, but those another page names with theirs", () => {
    // GIVEN
    const deep = (): HeadingSection[] => [
      { id: "d.md#概要", depth: 2, line: 3 },
      { id: "d.md#統計", depth: 3, line: 5 },
      { id: "d.md#述語", depth: 4, line: 7 },
      { id: "d.md#例", depth: 5, line: 9 },
      { id: "d.md#作り方", depth: 4, line: 11 },
    ];

    // WHEN
    const result = [
      namedSections(["d.md#統計"], deep, new Set(["d.md#統計", "d.md#述語"])),
      namedSections(["d.md#述語"], deep, new Set(["d.md#統計", "d.md#述語"])),
      namedSections(["d.md#統計", "d.md#述語"], deep, new Set(["d.md#統計", "d.md#述語"])),
    ];

    // THEN
    expect(result).toEqual([
      { sections: ["d.md#統計", "d.md#作り方"], errors: [] },
      { sections: ["d.md#述語", "d.md#例"], errors: [] },
      { sections: ["d.md#統計", "d.md#述語", "d.md#例", "d.md#作り方"], errors: [] },
    ]);
  });

  it("rejects an id that is no heading of a document of the specification", () => {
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

describe("sharedSectionErrors", () => {
  it("lists a section another page shows, and byte tables of a section the page above does not show", () => {
    // GIVEN
    const module = { slug: "m", entry: { dir: "m" } } as ModuleSpec;
    const pages = [
      { id: "m/a", parent: "m", sections: ["m/a.md#流れ"] },
      { id: "m/b", parent: "m", document: "m/a.md" },
      { id: "m/c", parent: "m", tables: ["m/c.md#並び"] },
      { id: "m/d", parent: "m/a", tables: ["m/c.md#並び"] },
      { id: "m/e", parent: "m", tables: ["x/y.md#外"] },
    ];

    // WHEN
    const result = sharedSectionErrors(pages, [module]);

    // THEN
    expect(result).toEqual([
      "m/a sections: m/a.md#流れ is shown by another page",
      "m/d tables: m/c.md#並び is not a section the page above shows",
      "m/e tables: x/y.md#外 is not a section the page above shows",
    ]);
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
