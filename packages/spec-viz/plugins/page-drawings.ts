import type { PageTexts } from "../c4/texts.ts";
import { itemStartingWith, sectionItems } from "../extract/coverage-sections.ts";
import type { DocumentLines } from "../extract/model-flows.ts";
import { choiceTable, type PageChoiceTable, sectionTables } from "../site/choices.ts";
import type { PageFlowGroup, PageNote } from "../site/flows.ts";
import { type PageInterval, pageInterval } from "../site/intervals.ts";
import { type PageReferences, sectionReferences } from "../site/references.ts";

/** The tables the reader picks a row of, the interval diagrams and the lists of references of a module's page. */
export interface ModuleDrawings {
  choices: PageChoiceTable[];
  intervals: PageInterval[];
  references: PageReferences[];
}

/**
 * The drawings the page's texts name in the module's documents (`documents`), and the list of references of each
 * document the page shows the whole of (`coverage.finished`). Throws, listing every mismatch: a table or a section the
 * documents do not have, and the reasons each one cannot be drawn.
 */
export function moduleDrawings(
  texts: PageTexts | undefined,
  documents: DocumentLines[],
  where: string,
): ModuleDrawings {
  const errors: string[] = [];
  const sections = documents.flatMap((document) =>
    document.sections.map((section) => ({ section, document, offset: document.offset })),
  );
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
  const references = sections.flatMap(({ section, document }) => {
    if (section.title !== referencesTitle || !finished.includes(document.document)) return [];
    const read = sectionReferences(section, document.title);
    return "errors" in read
      ? fail(errors, ...read.errors.map((error) => `${where} references ${section.id}: ${error}`))
      : [read.references];
  });
  if (errors.length > 0) throw new Error(`the texts do not match the specification:\n${errors.join("\n")}`);
  return { choices, intervals, references };
}

/** The title of the section of a document that lists what it refers to. */
const referencesTitle = "参考資料";

function fail(errors: string[], ...found: string[]): never[] {
  errors.push(...found);
  return [];
}

/** The page's flow groups with the tables, the interval diagrams and the notes below diagrams in the group of the module. */
export function withDrawings(
  groups: PageFlowGroup[],
  drawings: ModuleDrawings,
  notes: Record<string, PageNote[]>,
): PageFlowGroup[] {
  const { choices, intervals } = drawings;
  const added = {
    ...(choices.length > 0 ? { choices } : {}),
    ...(intervals.length > 0 ? { intervals } : {}),
    ...(Object.keys(notes).length > 0 ? { notes } : {}),
  };
  if (Object.keys(added).length === 0) return groups;
  const own = groups.find((group) => group.part === undefined);
  if (!own) return [{ flows: [], ...added }, ...groups];
  return groups.map((group) => (group === own ? { ...group, ...added } : group));
}
