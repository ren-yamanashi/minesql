import { acrossModules } from "../extract/across-documents.ts";
import { type CoverageSection, documentGroup, specSections } from "../extract/coverage-sections.ts";
import { specData } from "../extract/spec-data.ts";
import { modelsDir, readModelDiagrams } from "../plugins/module-pages.ts";
import { pageDrawings, siteDrawings } from "../plugins/page-coverage.ts";
import { relationSlugs } from "../plugins/relation-pages.ts";
import { specRoot, writeModel } from "../plugins/spec-model.ts";
import { readTexts, textsDir } from "../plugins/texts-files.ts";
import { pageDisplays } from "../site/display-coverage.ts";
import { shownText } from "../site/display-words.ts";
import { pageTexts } from "../site/pages.ts";
import { partWays, unshownSection } from "../site/part-coverage.ts";
import { coverageReport } from "../site/section-coverage.ts";

// Counts the sections of the specification a page shows (the `coverage` of texts/<page>.yaml) by module, and the parts
// of the sections (items, paragraphs, tables, diagrams) shown, left for later, told by the tables of support and not
// assigned, and lists the sections no page shows. A section told by a table of support as a whole is counted in
// neither the covered nor the uncovered sections, and listed apart. A group given as the argument (`002_connection`)
// lists only its own sections. The site is built first, so that the parts the pages show are counted as built.
const only = process.argv[2];
const sitePages = await writeModel();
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
const drawingsOf = (page: (typeof sitePages)[number]) => {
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
const { groups, uncovered, laterSections, supportSections, later, support, unassigned } = coverageReport(
  pages,
  spec,
  partsOf,
);
const inGroup = (id: string) => only === undefined || documentGroup(id.slice(0, id.indexOf("#"))) === only;

const width = Math.max(...groups.map(({ group }) => group.length), "total".length);
const columns = ["covered", "uncovered", "parts shown", "later", "support", "unassigned"];
const row = (name: string, values: (number | string)[]) =>
  [name.padEnd(width), ...values.map((value, index) => String(value).padStart(columns[index]?.length ?? 0))].join("  ");
const shown = groups.filter(({ group }) => only === undefined || group === only);
const sum = (pick: (group: (typeof groups)[number]) => number) =>
  shown.reduce((total, group) => total + pick(group), 0);
console.log(row("group", columns));
for (const { group, covered, uncovered: left, parts } of shown) {
  console.log(row(group, [covered, left, parts.shown, parts.later, parts.support, parts.unassigned]));
}
console.log(
  row("total", [
    sum((group) => group.covered),
    sum((group) => group.uncovered),
    sum((group) => group.parts.shown),
    sum((group) => group.parts.later),
    sum((group) => group.parts.support),
    sum((group) => group.parts.unassigned),
  ]),
);

const listed = uncovered.filter(inGroup);
console.log(`\nSections no page shows (${listed.length}):`);
for (const id of listed) console.log(`  ${id}`);
const deferred = laterSections.filter(inGroup);
if (deferred.length > 0) console.log(`\nSections a page leaves for later (${deferred.length}):`);
for (const id of deferred) console.log(`  ${id}`);
const told = supportSections.filter(inGroup);
if (told.length > 0) console.log(`\nSections the tables of support tell as a whole (${told.length}):`);
for (const id of told) console.log(`  ${id}`);

for (const [title, found] of [
  ["Parts of the shown sections left for later", later],
  ["Parts of the shown sections the tables of support tell", support],
  ["Parts of the shown sections not assigned", unassigned],
] as const) {
  const own = found.filter(({ section }) => inGroup(section));
  if (own.length === 0) continue;
  console.log(`\n${title}:`);
  for (const { section, parts } of own) console.log(`  ${section}: ${parts.join(" / ")}`);
}
