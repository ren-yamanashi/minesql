import { acrossModules } from "../extract/across-documents.ts";
import { type CoverageSection, specSections } from "../extract/coverage-sections.ts";
import { specData } from "../extract/spec-data.ts";
import { pageDisplays } from "../site/display-coverage.ts";
import { shownText } from "../site/display-words.ts";
import { pageTexts, type SitePage } from "../site/pages.ts";
import { partWays, unshownSection } from "../site/part-coverage.ts";
import { coverageReport, siteDrawings } from "../site/section-coverage.ts";
import { modelsDir, readModelDiagrams } from "./module-pages.ts";
import { pageDrawings } from "./page-coverage.ts";
import { relationSlugs } from "./relation-pages.ts";
import { specRoot } from "./spec-model.ts";
import { readTexts, textsDir } from "./texts-files.ts";

/**
 * The report of the sections of the specification the pages show (see coverageReport), with the parts of the sections
 * counted as `sitePages`, the pages the site builds (see writeModel), show them.
 */
export async function siteCoverage(sitePages: SitePage[]): Promise<ReturnType<typeof coverageReport>> {
  const spec = specSections(specRoot);
  const texts = readTexts(textsDir);
  const { modules, entries } = await specData(specRoot);
  const models = await readModelDiagrams(modelsDir, [...modules, ...acrossModules(specRoot, entries)], relationSlugs());
  const owners = new Map(
    Object.entries(texts).flatMap(([page, own]) =>
      Object.entries(own.coverage?.sections ?? {}).map(([id, shown]) => [id, { page, shown }] as const),
    ),
  );
  const pages = Object.fromEntries(Object.entries(texts).map(([page, own]) => [page, own.coverage]));
  const displays = pageDisplays(pages, spec);
  const drawingsOf = (page: SitePage) => {
    const shownAs = (text: string) => shownText(displays(pageTexts(page)), text);
    return pageDrawings(page, models, texts[pageTexts(page)], spec, shownAs);
  };
  // A section's coverage may name a drawing or a model of any page.
  const site = siteDrawings(sitePages.map(drawingsOf));
  const partsOf = (section: CoverageSection) => {
    const owner = owners.get(section.id);
    const page = owner && sitePages.find((candidate) => pageTexts(candidate) === owner.page);
    if (!owner || !page) return unshownSection(section);
    return partWays(section, owner.shown, { ...drawingsOf(page), ...site }, section.id);
  };
  return coverageReport(pages, spec, partsOf);
}
