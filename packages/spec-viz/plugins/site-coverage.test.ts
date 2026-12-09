import { describe, expect, it } from "vite-plus/test";
import { moduleTableId } from "../extract/overview.ts";
import { overviewPage, type SitePage } from "../site/pages.ts";
import { siteCoverage } from "./site-coverage.ts";

// siteCoverage reads the specification, the texts and the models, which takes a few seconds.
const readingTime = 30_000;

describe("siteCoverage", () => {
  it(
    "counts the sections the texts name as covered, but no part of them as shown when the site builds no page",
    async () => {
      // GIVEN
      const pages: SitePage[] = [];

      // WHEN
      const { groups } = await siteCoverage(pages);

      // THEN
      expect({
        covered: groups.some((group) => group.covered > 0),
        shown: groups.filter((group) => group.parts.shown > 0).map((group) => group.group),
      }).toEqual({ covered: true, shown: [] });
    },
    readingTime,
  );

  it(
    "counts the parts of the sections of the overview as shown by the overview's page, as the site builds it",
    async () => {
      // GIVEN
      const pages: SitePage[] = [{ ...overviewPage, drawnTables: [moduleTableId] }];

      // WHEN
      const { groups } = await siteCoverage(pages);

      // THEN
      expect(groups.filter((group) => group.parts.shown > 0).map((group) => group.group)).toEqual(["README.md"]);
    },
    readingTime,
  );
});
