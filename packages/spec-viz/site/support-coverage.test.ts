import { describe, expect, it } from "vite-plus/test";
import type { CoverageTexts } from "../c4/texts-yaml-coverage.ts";
import { coverageSections, type SpecSections } from "../extract/coverage-sections.ts";
import type { PageDrawings } from "./section-coverage.ts";
import {
  hiddenTexts,
  ownTexts,
  supportedDiagrams,
  supportedParts,
  supportShownErrors,
  unsupportedPageErrors,
} from "./support-coverage.ts";

const document = ["## 構成", "", "- a: x", "- b: y", "", "| 欄 |", "| --- |", "| z |", "", "## 違い", "", "本文"].join(
  "\n",
);
const spec: SpecSections = new Map([["m/a.md", coverageSections(document, "m/a.md")]]);
const pages: Record<string, CoverageTexts> = {
  m: {
    finished: [],
    sections: {
      "m/a.md#構成": { drawn: ["m"], support: ["b:", "m/a.md#構成"] },
      "m/a.md#違い": { support: true },
    },
  },
};
const drawings: PageDrawings = { drawn: new Map(), models: new Map(), texts: new Map(), writes: new Set() };

describe("supportedParts", () => {
  it("takes the parts support names, a table by its id, and every part of a section with support: true", () => {
    // WHEN
    const result = supportedParts(pages, spec);

    // THEN
    expect(result.map(({ page, section, part }) => [page, section, part.text])).toEqual([
      ["m", "m/a.md#構成", "b: y"],
      ["m", "m/a.md#構成", "m/a.md#構成"],
      ["m", "m/a.md#違い", "本文"],
    ]);
  });
});

describe("hiddenTexts", () => {
  it("takes the texts of the parts of support but the tables and the diagrams", () => {
    // WHEN
    const result = hiddenTexts(supportedParts(pages, spec));

    // THEN
    expect([...result]).toEqual(["b: y", "本文"]);
  });
});

describe("supportedDiagrams", () => {
  it("takes the flowcharts, the sequence diagrams and the state diagrams of support by the keys of their titles, but no table or class diagram", () => {
    // GIVEN: input(string)
    const mermaid = (source: string) => ["```mermaid", source, "```", ""].join("\n");
    const diagrams = [
      "## 流れ",
      "",
      mermaid("flowchart TD\n    A --> B"),
      mermaid("sequenceDiagram\n    A->>B: x"),
      mermaid("stateDiagram-v2\n    [*] --> A"),
      mermaid("classDiagram\n    class A"),
      "| 欄 |",
      "| --- |",
      "| z |",
    ].join("\n");
    const own: SpecSections = new Map([["m/b.md", coverageSections(diagrams, "m/b.md")]]);
    const supported = supportedParts({ m: { finished: [], sections: { "m/b.md#流れ": { support: true } } } }, own);

    // WHEN
    const result = supportedDiagrams(supported);

    // THEN
    expect(result).toEqual(["flows m/b.md#流れ", "sequences m/b.md#流れ", "states m/b.md#流れ"]);
  });
});

describe("ownTexts", () => {
  it("takes the texts of the parts of the sections the coverage names but the drawings and the parts of support", () => {
    // WHEN
    const result = ownTexts(pages.m, spec);

    // THEN
    expect([...result]).toEqual(["a: x"]);
  });

  it("takes nothing for a page without coverage", () => {
    // WHEN
    const result = ownTexts(undefined, spec);

    // THEN
    expect([...result]).toEqual([]);
  });
});

describe("supportShownErrors", () => {
  it("finds a part of support a page shows as a text, as a table its coverage does not name, or as a section written", () => {
    // GIVEN
    const own: PageDrawings = {
      ...drawings,
      drawn: new Map([
        ["m/a.md#構成", "table"],
        ["m/a.md#違い", "prose"],
      ]),
    };
    const other: PageDrawings = { ...drawings, texts: new Map([["b: y", "compare"]]) };

    // WHEN
    const result = supportShownErrors(supportedParts(pages, spec), { m: own, n: other });

    // THEN
    expect(result).toEqual([
      "m coverage m/a.md#構成 support: m/a.md#構成 is shown by table m/a.md#構成",
      "m coverage m/a.md#違い support: 本文 is shown by prose m/a.md#違い",
      "m coverage m/a.md#構成 support: b: y is shown by compare on n",
    ]);
  });

  it("leaves out a drawing the section's coverage names in drawn, which partWays finds", () => {
    // GIVEN
    const named: Record<string, CoverageTexts> = {
      m: { finished: [], sections: { "m/a.md#構成": { drawn: ["m/a.md#構成"], support: ["m/a.md#構成"] } } },
    };
    const own: PageDrawings = { ...drawings, drawn: new Map([["m/a.md#構成", "table"]]) };

    // WHEN
    const result = supportShownErrors(supportedParts(named, spec), { m: own });

    // THEN
    expect(result).toEqual([]);
  });

  it("finds a part of support a page shows as a text as the page writes the part", () => {
    // GIVEN
    const other: PageDrawings = {
      ...drawings,
      texts: new Map([["b: Y", "notes"]]),
      shownAs: (text) => text.replace("y", "Y"),
    };

    // WHEN
    const result = supportShownErrors(supportedParts(pages, spec), { n: other });

    // THEN
    expect(result).toEqual(["m coverage m/a.md#構成 support: b: y is shown by notes on n"]);
  });

  it("leaves out a text another page shows as a part of its own section", () => {
    // GIVEN
    const other: PageDrawings = { ...drawings, texts: new Map([["b: y", "notes"]]) };

    // WHEN
    const result = supportShownErrors(supportedParts(pages, spec), { n: other }, { n: new Set(["b: y"]) });

    // THEN
    expect(result).toEqual([]);
  });
});

describe("unsupportedPageErrors", () => {
  it("finds each section using support on a page whose module has no table of support", () => {
    // WHEN
    const result = unsupportedPageErrors({ m: pages.m, n: pages.m }, (page) => page === "n");

    // THEN
    expect(result).toEqual([
      "m coverage m/a.md#構成 support: the page's module has no table of support",
      "m coverage m/a.md#違い support: the page's module has no table of support",
    ]);
  });
});
