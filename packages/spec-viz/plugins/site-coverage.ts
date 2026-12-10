import { acrossModules } from "../extract/across-documents.ts";
import { type CoverageSection, specSections } from "../extract/coverage-sections.ts";
import { specData } from "../extract/spec-data.ts";
import { childPages } from "../site/children.ts";
import { pageDisplays } from "../site/display-coverage.ts";
import { shownText } from "../site/display-words.ts";
import { pageTexts, type SitePage } from "../site/pages.ts";
import { partWays, unshownSection } from "../site/part-coverage.ts";
import { coverageReport } from "../site/coverage-report.ts";
import { siteDrawings } from "../site/section-coverage.ts";
import { drawingTakers, takenDrawings, takenSources } from "./child-drawings.ts";
import { modelsDir, readModelDiagrams } from "./module-pages.ts";
import { pageDrawings } from "./page-coverage.ts";
import { moduleDocumentPaths } from "./page-scopes.ts";
import { relationModules, relationSlugs } from "./relation-pages.ts";
import { sectionIndex } from "./section-index.ts";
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
  const across = acrossModules(specRoot, entries);
  const models = await readModelDiagrams(modelsDir, [...modules, ...across], relationSlugs());
  // The drawings each page takes from other pages, as writeModel finds them.
  const all = [...modules, ...relationModules(specRoot, entries), ...across];
  const index = sectionIndex(specRoot);
  const children = childPages(all, texts, moduleDocumentPaths(specRoot, all), index.headings);
  const taken = takenDrawings(drawingTakers(children, texts).takers, models, index, texts).taken;
  const sources = takenSources(taken, children, texts, models);
  const owners = new Map(
    Object.entries(texts).flatMap(([page, own]) =>
      Object.entries(own.coverage?.sections ?? {}).map(([id, shown]) => [id, { page, shown }] as const),
    ),
  );
  const pages = Object.fromEntries(Object.entries(texts).map(([page, own]) => [page, own.coverage]));
  const displays = pageDisplays(pages, spec);
  const drawingsOf = (page: SitePage) => {
    const shownAs = (text: string) => shownText(displays(pageTexts(page)), text);
    return pageDrawings(page, models, texts[pageTexts(page)], spec, shownAs, sources.get(pageTexts(page)));
  };
  // A section's coverage may name a drawing or a model of any page.
  const site = siteDrawings(sitePages.map(drawingsOf), models);
  const partsOf = (section: CoverageSection) => {
    const owner = owners.get(section.id);
    const page = owner && sitePages.find((candidate) => pageTexts(candidate) === owner.page);
    if (!owner || !page) return unshownSection(section);
    return partWays(section, owner.shown, { ...drawingsOf(page), ...site }, section.id);
  };
  return coverageReport(pages, spec, partsOf);
}
