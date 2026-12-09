import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vite-plus/test";
import type { CoverageTexts } from "../c4/texts-yaml-coverage.ts";
import { coverageSections, type SpecSections, specSections } from "../extract/coverage-sections.ts";
import { readTexts, textsDir } from "../plugins/texts-files.ts";
import { partWays, unshownSection } from "./part-coverage.ts";
import { coverageErrors, coverageReport, finishedErrors, type PageDrawings, siteDrawings } from "./section-coverage.ts";

const document = [
  "# 題",
  "",
  "## 構成",
  "",
  "- a: x",
  "- b: y",
  "",
  "## 規則",
  "",
  "本文",
  "",
  "## 補足",
  "",
  "- c",
].join("\n");
const spec: SpecSections = new Map([["m/a.md", coverageSections(document, "m/a.md")]]);
const page: PageDrawings = {
  drawn: new Map([["m/a.md#構成", "interval"]]),
  models: new Map([["m/x.md", ["m/a.md#規則"]]]),
  claims: new Set(["m/a.md#補足"]),
  texts: new Map([["c", "claims"]]),
  writes: new Set(["c"]),
};

describe("siteDrawings", () => {
  it("gathers the drawings, the models, the texts written whole and the noted texts of the pages", () => {
    // GIVEN
    const other: PageDrawings = {
      drawn: new Map([["m/o.md", "sequenceDiagram"]]),
      models: new Map([["m/y.md", ["m/a.md#構成"]]]),
      texts: new Map(),
      writes: new Set(["d"]),
      noted: new Map([
        ["m/a.md#構成", new Set(["f"])],
        ["m/a.md#補足", new Set(["g"])],
      ]),
    };
    const noting: PageDrawings = { ...page, noted: new Map([["m/a.md#構成", new Set(["e"])]]) };

    // WHEN
    const result = siteDrawings([noting, other]);

    // THEN
    expect(result).toEqual({
      drawn: new Map([
        ["m/a.md#構成", "interval"],
        ["m/o.md", "sequenceDiagram"],
      ]),
      models: new Map([
        ["m/x.md", ["m/a.md#規則"]],
        ["m/y.md", ["m/a.md#構成"]],
      ]),
      writes: new Set(["c", "d"]),
      noted: new Map([
        ["m/a.md#構成", new Set(["e", "f"])],
        ["m/a.md#補足", new Set(["g"])],
      ]),
    });
  });
});

describe("coverageErrors", () => {
  it("finds nothing when every part of the sections of a finished document is shown or left for later", () => {
    // GIVEN: input(CoverageTexts)
    const coverage: CoverageTexts = {
      finished: ["m/a.md"],
      sections: {
        "m/a.md#構成": { drawn: ["m/a.md#構成"], read: ["a:"], later: ["b:"] },
        "m/a.md#規則": { models: ["m/x.md"], read: ["本文"] },
        "m/a.md#補足": { claims: true },
      },
    };

    // WHEN
    const result = coverageErrors(coverage, page, spec, "m");

    // THEN
    expect(result).toEqual([]);
  });

  it("finds a section not in the specification, words of no part, a drawing not of the section, parts not shown, and a drawing or model not drawn", () => {
    // GIVEN: input(CoverageTexts)
    const coverage: CoverageTexts = {
      finished: ["m/a.md"],
      sections: {
        "m/a.md#ない": { by: ["m/a.md#構成"] },
        "m/a.md#構成": { drawn: ["m/a.md#表"], later: ["z"] },
        "m/a.md#規則": { models: ["m/y.md"], read: ["本文"] },
      },
    };

    // WHEN
    const result = coverageErrors(coverage, page, spec, "m");

    // THEN
    expect(result).toEqual([
      "m coverage m/a.md#ない: not a section of the specification with a text of its own",
      "m coverage m/a.md#構成 later: no one part starts with z",
      "m coverage m/a.md#構成: the item a: x is not shown",
      "m coverage m/a.md#構成: the item b: y is not shown",
      "m coverage m/a.md#構成: m/a.md#表 is not drawn",
      "m coverage m/a.md#規則: the model m/y.md is not drawn",
    ]);
  });

  it("finds nothing when the parts of a finished document not shown are left to the table of support", () => {
    // GIVEN: input(CoverageTexts)
    const coverage: CoverageTexts = {
      finished: ["m/a.md"],
      sections: {
        "m/a.md#構成": { drawn: ["m/a.md#構成"], read: ["a:"], support: ["b:"] },
        "m/a.md#規則": { support: true },
        "m/a.md#補足": { claims: true },
      },
    };

    // WHEN
    const result = coverageErrors(coverage, page, spec, "m");

    // THEN
    expect(result).toEqual([]);
  });

  it("finds a section named as claims that the page does not show as claims", () => {
    // GIVEN: input(CoverageTexts)
    const coverage: CoverageTexts = {
      finished: [],
      sections: { "m/a.md#規則": { claims: true }, "m/a.md#補足": { claims: true } },
    };

    // WHEN
    const result = coverageErrors(coverage, { ...page, claims: new Set(["m/a.md#規則"]) }, spec, "m");

    // THEN
    expect(result).toEqual(["m coverage m/a.md#補足: the page does not show it as claims"]);
  });

  it("leaves the parts not shown of a document not finished out of the errors", () => {
    // GIVEN: input(CoverageTexts)
    const coverage: CoverageTexts = { finished: [], sections: { "m/a.md#構成": { drawn: ["m/a.md#構成"] } } };

    // WHEN
    const result = coverageErrors(coverage, page, spec, "m");

    // THEN
    expect(result).toEqual([]);
  });
});

describe("finishedErrors", () => {
  it("finds the sections of a finished document no page shows, a section two pages name, and by that names no drawing", () => {
    // GIVEN: input(Record<string, CoverageTexts>)
    const pages: Record<string, CoverageTexts> = {
      one: { finished: ["m/a.md", "m/b.md"], sections: { "m/a.md#構成": { by: ["m/a.md#規則"] } } },
      two: { finished: [], sections: { "m/a.md#構成": { by: ["m/a.md#規則"] } } },
    };

    // WHEN
    const result = finishedErrors(pages, spec);

    // THEN
    expect(result).toEqual([
      "coverage: m/a.md#構成 is named by more than one page",
      "coverage m/a.md#構成: m/a.md#規則 is not shown by a drawing",
      "coverage finished: m/a.md#規則 is not shown",
      "coverage finished: m/a.md#補足 is not shown",
      "coverage finished: m/b.md is not a document of the specification",
    ]);
  });

  it("finds by that names a section the table of support tells as a whole, and passes that section in a finished document", () => {
    // GIVEN: input(Record<string, CoverageTexts>)
    const pages: Record<string, CoverageTexts> = {
      one: {
        finished: ["m/a.md"],
        sections: {
          "m/a.md#構成": { by: ["m/a.md#規則"] },
          "m/a.md#規則": { support: true },
          "m/a.md#補足": { claims: true },
        },
      },
    };

    // WHEN
    const result = finishedErrors(pages, spec);

    // THEN
    expect(result).toEqual(["coverage m/a.md#構成: m/a.md#規則 is not shown by a drawing"]);
  });

  it("finds every section of the documents the texts of the site say are finished shown", () => {
    // GIVEN
    const root = fileURLToPath(new URL("../../../docs/specification", import.meta.url));
    const pages = Object.fromEntries(Object.entries(readTexts(textsDir)).map(([id, texts]) => [id, texts.coverage]));

    // WHEN
    const result = finishedErrors(pages, specSections(root));

    // THEN
    expect(result).toEqual([]);
  });
});

describe("coverageReport", () => {
  it("counts the shown sections and their parts by group, and lists the other sections and the parts left for later or not assigned", () => {
    // GIVEN: input(Record<string, CoverageTexts>)
    const pages: Record<string, CoverageTexts> = {
      one: {
        finished: [],
        sections: {
          "m/a.md#構成": { drawn: ["m/a.md#構成"], read: ["a:"], later: ["b:"] },
          "m/a.md#規則": { models: ["m/x.md"] },
        },
      },
    };
    const partsOf = (section: Parameters<typeof unshownSection>[0]) => {
      const shown = pages.one?.sections[section.id];
      return shown ? partWays(section, shown, page, section.id) : unshownSection(section);
    };

    // WHEN
    const result = coverageReport(pages, spec, partsOf);

    // THEN
    expect(result).toEqual({
      groups: [{ group: "m", covered: 2, uncovered: 1, parts: { shown: 1, later: 1, support: 0, unassigned: 2 } }],
      uncovered: ["m/a.md#補足"],
      laterSections: [],
      supportSections: [],
      later: [{ section: "m/a.md#構成", parts: ["b: y"] }],
      support: [],
      unassigned: [{ section: "m/a.md#規則", parts: ["本文"] }],
    });
  });

  it("counts a section the table of support tells as a whole as neither shown nor not shown, lists it apart, and lists the parts of support of a shown section", () => {
    // GIVEN: input(Record<string, CoverageTexts>)
    const pages: Record<string, CoverageTexts> = {
      one: {
        finished: ["m/a.md"],
        sections: {
          "m/a.md#構成": { drawn: ["m/a.md#構成"], read: ["a:"], support: ["b:"] },
          "m/a.md#規則": { support: true },
        },
      },
    };
    const partsOf = (section: Parameters<typeof unshownSection>[0]) => {
      const shown = pages.one?.sections[section.id];
      return shown ? partWays(section, shown, page, section.id) : unshownSection(section);
    };

    // WHEN
    const result = coverageReport(pages, spec, partsOf);

    // THEN
    expect(result).toEqual({
      groups: [{ group: "m", covered: 1, uncovered: 1, parts: { shown: 1, later: 0, support: 2, unassigned: 1 } }],
      uncovered: ["m/a.md#補足"],
      laterSections: [],
      supportSections: ["m/a.md#規則"],
      later: [],
      support: [{ section: "m/a.md#構成", parts: ["b: y"] }],
      unassigned: [],
    });
  });

  it("counts a section left for later as a whole as not shown, lists it apart, and counts its parts as left for later", () => {
    // GIVEN: input(Record<string, CoverageTexts>)
    const pages: Record<string, CoverageTexts> = {
      one: { finished: ["m/a.md"], sections: { "m/a.md#構成": { later: true } } },
    };
    const partsOf = (section: Parameters<typeof unshownSection>[0]) => {
      const shown = pages.one?.sections[section.id];
      return shown ? partWays(section, shown, page, section.id) : unshownSection(section);
    };

    // WHEN
    const result = coverageReport(pages, spec, partsOf);

    // THEN
    expect(result).toEqual({
      groups: [{ group: "m", covered: 0, uncovered: 3, parts: { shown: 0, later: 2, support: 0, unassigned: 2 } }],
      uncovered: ["m/a.md#規則", "m/a.md#補足"],
      laterSections: ["m/a.md#構成"],
      supportSections: [],
      later: [],
      support: [],
      unassigned: [],
    });
  });
});
