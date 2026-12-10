import { documentGroup } from "../extract/coverage-sections.ts";
import { siteCoverage } from "../plugins/site-coverage.ts";
import { writeModel } from "../plugins/spec-model.ts";

// Counts the sections of the specification a page shows (the `coverage` of texts/<page>.yaml) by module, and the parts
// of the sections (items, paragraphs, tables, diagrams) shown, left for later, told by the tables of support, shown on
// no page as the site decided (`omit`) and not assigned, and lists the sections no page shows. A section told by a
// table of support or omitted as a whole is counted in neither the covered nor the uncovered sections, and listed
// apart. A group given as the argument (`002_connection`) lists only its own sections. The site is built first, so
// that the parts the pages show are counted as built.
const only = process.argv[2];
const { groups, uncovered, laterSections, supportSections, omitSections, later, support, omit, unassigned } =
  await siteCoverage(await writeModel());
const inGroup = (id: string) => only === undefined || documentGroup(id.slice(0, id.indexOf("#"))) === only;

const width = Math.max(...groups.map(({ group }) => group.length), "total".length);
const columns = ["covered", "uncovered", "parts shown", "later", "support", "omit", "unassigned"];
const row = (name: string, values: (number | string)[]) =>
  [name.padEnd(width), ...values.map((value, index) => String(value).padStart(columns[index]?.length ?? 0))].join("  ");
const shown = groups.filter(({ group }) => only === undefined || group === only);
const sum = (pick: (group: (typeof groups)[number]) => number) =>
  shown.reduce((total, group) => total + pick(group), 0);
console.log(row("group", columns));
for (const { group, covered, uncovered: left, parts } of shown) {
  console.log(row(group, [covered, left, parts.shown, parts.later, parts.support, parts.omit, parts.unassigned]));
}
console.log(
  row("total", [
    sum((group) => group.covered),
    sum((group) => group.uncovered),
    sum((group) => group.parts.shown),
    sum((group) => group.parts.later),
    sum((group) => group.parts.support),
    sum((group) => group.parts.omit),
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
const omitted = omitSections.filter(inGroup);
if (omitted.length > 0) console.log(`\nSections the site shows on no page as a whole (${omitted.length}):`);
for (const id of omitted) console.log(`  ${id}`);

for (const [title, found] of [
  ["Parts of the shown sections left for later", later],
  ["Parts of the shown sections the tables of support tell", support],
  ["Parts of the shown sections the site shows on no page", omit],
  ["Parts of the shown sections not assigned", unassigned],
] as const) {
  const own = found.filter(({ section }) => inGroup(section));
  if (own.length === 0) continue;
  console.log(`\n${title}:`);
  for (const { section, parts } of own) console.log(`  ${section}: ${parts.join(" / ")}`);
}
