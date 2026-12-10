import type { PhrasingContent } from "mdast";
import type { CoverageSection } from "../extract/coverage-sections.ts";
import { inlineMarkdown } from "../extract/markdown.ts";
import { sectionTables } from "./choices.ts";

/** A cell of a table of the specification: its inline Markdown, drawn as the specification writes it. */
export type SpecCell = PhrasingContent[];

/** A table of the specification as written, under the heading it is written under. */
export interface SpecTable {
  id: string;
  /** The nearest `####` heading above the table in its section, or else the section's title. */
  heading: string;
  header: SpecCell[];
  /** The rows, each with the text of its cells that the words the reader types are looked for in (see wordsOf). */
  rows: { cells: SpecCell[]; text: string }[];
}

/** Tables of the specification shown as written under one title, with a box that keeps the rows holding the words typed. */
export interface PageSpecTables {
  /** The id of its first table. */
  id: string;
  title: string;
  /** Orders the page's drawings as the documents write them: the line of its first table. */
  at: number;
  tables: SpecTable[];
}

/** A section of the page's documents, after `offset` lines of the documents before it. */
interface PlacedSection {
  section: CoverageSection;
  offset: number;
}

/** The value without the places in the Markdown its nodes carry, which the page does not draw. */
export const withoutPositions = <T>(value: T): T =>
  JSON.parse(JSON.stringify(value, (key, kept: unknown) => (key === "position" ? undefined : kept))) as T;

/** The words of a text, as they are compared: the forms of a letter told apart by width or case are one. */
export function wordsOf(text: string): string[] {
  return text.normalize("NFKC").toLowerCase().split(/\s+/).filter(Boolean);
}

/**
 * The tables the page's texts name (`texts`: the ids of the tables, keyed by the title they are shown under) as the page
 * shows them. Lists why one cannot be: a title without a table, and a table the page's documents do not have.
 */
export function pageSpecTables(
  texts: Record<string, string[]> | undefined,
  sections: PlacedSection[],
  where: string,
): { tables: PageSpecTables[]; errors: string[] } {
  const errors: string[] = [];
  const found = sections.flatMap(({ section, offset }) => {
    const headings = tableHeadings(section);
    return sectionTables(section).map(({ id, table }, index) => {
      const [head, ...body] = table.children.map((row) => row.children.map((cell) => cell.children));
      const text = (cells: SpecCell[]) =>
        wordsOf(cells.map((cell) => inlineMarkdown(cell).replaceAll("`", "")).join(" "));
      const shown: SpecTable = {
        id,
        heading: headings[index] ?? section.title,
        header: withoutPositions(head ?? []),
        rows: body.map((cells) => ({ cells: withoutPositions(cells), text: text(cells).join(" ") })),
      };
      return { table: shown, at: offset + (table.position?.start.line ?? 0) };
    });
  });
  const tables = Object.entries(texts ?? {}).flatMap(([title, ids]): PageSpecTables[] => {
    const own = ids.flatMap((id) => {
      const table = found.find((candidate) => candidate.table.id === id);
      if (!table) errors.push(`${where} tables ${title}: ${id} is not a table of the page's documents`);
      return table ? [table] : [];
    });
    const [first] = own;
    if (ids.length === 0) errors.push(`${where} tables ${title}: no table`);
    if (!first || own.length < ids.length) return [];
    return [{ id: first.table.id, title, at: first.at, tables: own.map(({ table }) => table) }];
  });
  return { tables, errors };
}

/**
 * The heading each table of the section is under, in the order of sectionTables: the nearest `####` heading above it,
 * or the section's title when none is.
 */
function tableHeadings(section: CoverageSection): string[] {
  const headings: string[] = [];
  let heading = section.title;
  const visit = (node: CoverageSection["nodes"][number]) => {
    if (node.type === "table") headings.push(heading);
    else if ("children" in node) (node.children as CoverageSection["nodes"]).forEach(visit);
  };
  for (const node of section.nodes) {
    if (node.type === "heading") heading = inlineMarkdown(node.children);
    else visit(node);
  }
  return headings;
}

/** The indexes of the table's rows whose text holds every one of the words; every row's when there is none. */
export function keptRows(table: SpecTable, words: string[]): number[] {
  return table.rows.flatMap((row, index) => (words.every((word) => row.text.includes(word)) ? [index] : []));
}
