import type { PageTexts } from "../c4/texts.ts";
import { itemStartingWith, sectionItems } from "../extract/coverage-sections.ts";
import type { DocumentLines } from "../extract/model-flows.ts";
import type { PageBand } from "../site/bands.ts";
import { choiceTable, type PageChoiceTable, sectionTables } from "../site/choices.ts";
import type { PageFlowGroup, PageNote } from "../site/flows.ts";
import { type PageInterval, pageInterval } from "../site/intervals.ts";
import type { PageJoin } from "../site/joins.ts";
import { moduleLinks, type PageLinks } from "../site/links.ts";
import { type PageRanges, pageRanges } from "../site/ranges.ts";
import { type PageReferences, sectionReferences } from "../site/references.ts";
import { type PageProse, pageProse } from "../site/prose.ts";
import { type PageSpecTables, pageSpecTables } from "../site/spec-tables.ts";
import type { ModelDiagram } from "../extract/models.ts";
import type { PageSyntax } from "../site/syntax.ts";
import { type PageTimeline, pageTimelines } from "../site/timelines.ts";
import type { PageTree } from "../site/trees.ts";

/**
 * The tables the reader picks a row of, the interval diagrams, the drawings of links, the drawings of ranges, the
 * flows on one axis of time, the lists of references, and the tables and the sections shown as written (`specTables`,
 * `prose`) of a module's page.
 */
export interface ModuleDrawings {
  choices: PageChoiceTable[];
  intervals: PageInterval[];
  links: PageLinks[];
  ranges: PageRanges[];
  timelines?: PageTimeline[];
  references: PageReferences[];
  /** The band diagrams of models/ (see plugins/page-bands.ts). */
  bands?: PageBand[];
  specTables?: PageSpecTables[];
  prose?: PageProse[];
}

/**
 * The drawings the page's texts name in the module's documents (`documents`), the drawings of links and of ranges and
 * the flows on one axis of time of the module's models (`models`), and the list of references of each document the
 * page shows the whole of (`coverage.finished`) or whose references section its coverage names with `references: true`.
 * Throws, listing every mismatch: a table or a section the documents do not have, and the reasons each one cannot be
 * drawn.
 */
export function moduleDrawings(
  texts: PageTexts | undefined,
  documents: DocumentLines[],
  where: string,
  models: ModelDiagram[] = [],
): ModuleDrawings {
  const errors: string[] = [];
  const sections = documents.flatMap((document) =>
    document.sections.map((section) => ({ section, document, offset: document.offset })),
  );
  const links = moduleLinks(models, texts?.links, sections, where);
  errors.push(...links.errors);
  const placed = sections.map(({ section, offset }) => ({
    id: section.id,
    nodes: section.nodes,
    at: offset + section.line,
  }));
  const ranges = pageRanges(models, texts?.ranges, placed, where);
  errors.push(...ranges.errors);
  const timelines = pageTimelines(models, texts?.timelines, placed, where);
  errors.push(...timelines.errors);
  const specTables = pageSpecTables(texts?.tables, sections, where);
  const prose = pageProse(texts?.prose, sections, where);
  errors.push(...specTables.errors, ...prose.errors);
  const choices = Object.entries(texts?.choices ?? {}).flatMap(([id, own]) => {
    const found = sections.flatMap(({ section, offset }) =>
      sectionTables(section).flatMap((table) => (table.id === id ? [{ ...table, section, offset }] : [])),
    )[0];
    if (!found) return fail(errors, `${where} choices ${id}: not a table of the page's documents`);
    const read = choiceTable(id, found.table, own, found.offset);
    if ("errors" in read) return fail(errors, ...read.errors.map((error) => `${where} choices ${id}: ${error}`));
    if (own.intro === undefined) return [read.table];
    const intro = itemStartingWith(sectionItems(found.section.nodes), own.intro);
    if (!intro) return fail(errors, `${where} choices ${id}: no one item starts with ${own.intro}`);
    return [{ ...read.table, intro }];
  });
  const intervals = Object.entries(texts?.intervals ?? {}).flatMap(([id, own]) => {
    const found = sections.find(({ section }) => section.id === id);
    if (!found) return fail(errors, `${where} intervals ${id}: not a section of the page's documents`);
    const read = pageInterval(found.section, own, found.offset);
    return "errors" in read
      ? fail(errors, ...read.errors.map((error) => `${where} intervals ${id}: ${error}`))
      : [read.interval];
  });
  const finished = texts?.coverage?.finished ?? [];
  const listed = (id: string) => texts?.coverage?.sections[id]?.references === true;
  const references = sections.flatMap(({ section, document }) => {
    if (section.title !== referencesTitle) return [];
    if (!finished.includes(document.document) && !listed(section.id)) return [];
    const read = sectionReferences(section, document.title);
    return "errors" in read
      ? fail(errors, ...read.errors.map((error) => `${where} references ${section.id}: ${error}`))
      : [read.references];
  });
  if (errors.length > 0) throw new Error(`the texts do not match the specification:\n${errors.join("\n")}`);
  return {
    choices,
    intervals,
    links: links.links,
    ranges: ranges.ranges,
    ...(timelines.timelines.length > 0 ? { timelines: timelines.timelines } : {}),
    references,
    ...(specTables.tables.length > 0 ? { specTables: specTables.tables } : {}),
    ...(prose.prose.length > 0 ? { prose: prose.prose } : {}),
  };
}

/** The title of the section of a document that lists what it refers to. */
const referencesTitle = "参考資料";

function fail(errors: string[], ...found: string[]): never[] {
  errors.push(...found);
  return [];
}

/** The drawings of the page's texts and of models/ that are not flows of the specification (see page-details.ts). */
export type DetailDrawings = Pick<PageFlowGroup, "matrices" | "byteBands" | "formulas" | "compares">;

/**
 * The page's flow groups with the tables, the tables and the sections shown as written, the interval diagrams, the
 * drawings of links and of ranges, the flows on one axis of time, the trees, the syntax diagrams, the bands, the other
 * drawings of `details`, the notes below diagrams and the joins between drawings in the group of the module.
 */
export function withDrawings(
  groups: PageFlowGroup[],
  drawings: ModuleDrawings & { trees?: PageTree[]; joins?: PageJoin[]; syntax?: PageSyntax[] },
  notes: Record<string, PageNote[]>,
  details: DetailDrawings = {},
): PageFlowGroup[] {
  const { choices, intervals, links, ranges, trees = [], bands = [], joins = [], syntax = [] } = drawings;
  const { specTables = [], prose = [], timelines = [] } = drawings;
  const listed = Object.entries(details).filter(([, list]) => list !== undefined && list.length > 0);
  const added = {
    ...(choices.length > 0 ? { choices } : {}),
    ...(specTables.length > 0 ? { specTables } : {}),
    ...(prose.length > 0 ? { prose } : {}),
    ...(intervals.length > 0 ? { intervals } : {}),
    ...(links.length > 0 ? { links } : {}),
    ...(ranges.length > 0 ? { ranges } : {}),
    ...(timelines.length > 0 ? { timelines } : {}),
    ...(trees.length > 0 ? { trees } : {}),
    ...(syntax.length > 0 ? { syntax } : {}),
    ...(bands.length > 0 ? { bands } : {}),
    ...Object.fromEntries(listed),
    ...(Object.keys(notes).length > 0 ? { notes } : {}),
    ...(joins.length > 0 ? { joins } : {}),
  };
  if (Object.keys(added).length === 0) return groups;
  const own = groups.find((group) => group.part === undefined);
  if (!own) return [{ flows: [], ...added }, ...groups];
  return groups.map((group) => (group === own ? { ...group, ...added } : group));
}
