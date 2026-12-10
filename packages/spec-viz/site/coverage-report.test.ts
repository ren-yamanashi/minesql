import { describe, expect, it } from "vite-plus/test";
import type { CoverageTexts } from "../c4/texts-yaml-coverage.ts";
import { coverageSections, type SpecSections } from "../extract/coverage-sections.ts";
import { coverageReport } from "./coverage-report.ts";
import { partWays, unshownSection } from "./part-coverage.ts";
import type { PageDrawings } from "./section-coverage.ts";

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
  texts: new Map([["c", "notes"]]),
  writes: new Set(["c"]),
};
const sortedBy = (pages: Record<string, CoverageTexts>) => (section: Parameters<typeof unshownSection>[0]) => {
  const shown = pages.one?.sections[section.id];
  return shown ? partWays(section, shown, page, section.id) : unshownSection(section);
};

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

    // WHEN
    const result = coverageReport(pages, spec, sortedBy(pages));

    // THEN
    expect(result).toEqual({
      groups: [
        { group: "m", covered: 2, uncovered: 1, parts: { shown: 1, later: 1, support: 0, omit: 0, unassigned: 2 } },
      ],
      uncovered: ["m/a.md#補足"],
      laterSections: [],
      supportSections: [],
      omitSections: [],
      later: [{ section: "m/a.md#構成", parts: ["b: y"] }],
      support: [],
      omit: [],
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

    // WHEN
    const result = coverageReport(pages, spec, sortedBy(pages));

    // THEN
    expect(result).toEqual({
      groups: [
        { group: "m", covered: 1, uncovered: 1, parts: { shown: 1, later: 0, support: 2, omit: 0, unassigned: 1 } },
      ],
      uncovered: ["m/a.md#補足"],
      laterSections: [],
      supportSections: ["m/a.md#規則"],
      omitSections: [],
      later: [],
      support: [{ section: "m/a.md#構成", parts: ["b: y"] }],
      omit: [],
      unassigned: [],
    });
  });

  it("counts a section the site shows on no page as a whole as neither shown nor not shown, lists it apart, and lists the parts omitted of a shown section", () => {
    // GIVEN: input(Record<string, CoverageTexts>)
    const pages: Record<string, CoverageTexts> = {
      one: {
        finished: ["m/a.md"],
        sections: {
          "m/a.md#構成": { drawn: ["m/a.md#構成"], read: ["a:"], omit: ["b:"] },
          "m/a.md#規則": { omit: true },
        },
      },
    };

    // WHEN
    const result = coverageReport(pages, spec, sortedBy(pages));

    // THEN
    expect(result).toEqual({
      groups: [
        { group: "m", covered: 1, uncovered: 1, parts: { shown: 1, later: 0, support: 0, omit: 2, unassigned: 1 } },
      ],
      uncovered: ["m/a.md#補足"],
      laterSections: [],
      supportSections: [],
      omitSections: ["m/a.md#規則"],
      later: [],
      support: [],
      omit: [{ section: "m/a.md#構成", parts: ["b: y"] }],
      unassigned: [],
    });
  });

  it("counts a section left for later as a whole as not shown, lists it apart, and counts its parts as left for later", () => {
    // GIVEN: input(Record<string, CoverageTexts>)
    const pages: Record<string, CoverageTexts> = {
      one: { finished: ["m/a.md"], sections: { "m/a.md#構成": { later: true } } },
    };

    // WHEN
    const result = coverageReport(pages, spec, sortedBy(pages));

    // THEN
    expect(result).toEqual({
      groups: [
        { group: "m", covered: 0, uncovered: 3, parts: { shown: 0, later: 2, support: 0, omit: 0, unassigned: 2 } },
      ],
      uncovered: ["m/a.md#規則", "m/a.md#補足"],
      laterSections: ["m/a.md#構成"],
      supportSections: [],
      omitSections: [],
      later: [],
      support: [],
      omit: [],
      unassigned: [],
    });
  });
});
