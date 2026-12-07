import type { Table } from "mdast";
import type { ChoiceTexts } from "../c4/texts-yaml-drawings.ts";
import type { CoverageSection } from "../extract/coverage-sections.ts";
import { sectionParts, tableNames } from "../extract/section-parts.ts";
import { inlineMarkdown } from "../extract/markdown.ts";

/** A row of a table the reader picks: its cells (Markdown), and the values each column of the choice matches. */
export interface ChoiceRow {
  cells: string[];
  /** For each column of the choice, the values the cell stands for (`true` または `false` stands for both). */
  values: string[][];
}

/** A table of the specification the reader picks a row of by choosing a value of each column of `inputs`. */
export interface PageChoiceTable {
  id: string;
  title: string;
  /** Orders the page's diagrams and tables as the documents write them. */
  at: number;
  header: string[];
  /** The columns the reader chooses a value of, with the values to choose from in the order the table writes them. */
  inputs: { column: number; options: string[] }[];
  rows: ChoiceRow[];
  /** The item of the specification that says what the table lists (Markdown). */
  intro?: string;
}

/** The words between the values a cell stands for. */
const or = " または ";

/** The tables of a section, in the order written: `<section id>`, then `<section id> 2`... (see tableNames). */
export function sectionTables(section: CoverageSection): { id: string; table: Table }[] {
  const tables: Table[] = [];
  const visit = (node: CoverageSection["nodes"][number]) => {
    if (node.type === "table") tables.push(node);
    else if ("children" in node) (node.children as CoverageSection["nodes"]).forEach(visit);
  };
  section.nodes.forEach(visit);
  const name = tableNames(sectionParts(section), section.id);
  return tables.map((table, index) => ({ id: name(index), table }));
}

/**
 * The table as the reader picks its rows, `at` lines after the start of its section's document. Lists why it cannot be
 * picked: a column of `inputs` the table does not have, and each choice of values that picks no row or more than one.
 */
export function choiceTable(
  id: string,
  table: Table,
  texts: ChoiceTexts,
  offset: number,
): { table: PageChoiceTable } | { errors: string[] } {
  const [head, ...body] = table.children.map((row) => row.children.map((cell) => inlineMarkdown(cell.children).trim()));
  const header = head ?? [];
  const columns = texts.inputs.map((input) => header.indexOf(input));
  const missing = texts.inputs.filter((_, index) => columns[index] === -1);
  if (missing.length > 0) return { errors: missing.map((input) => `the table has no column ${input}`) };
  const rows = body.map((cells) => ({ cells, values: columns.map((column) => (cells[column] ?? "").split(or)) }));
  const inputs = columns.map((column, index) => ({
    column,
    options: [...new Set(rows.flatMap((row) => row.values[index] ?? []))],
  }));
  const errors = choices(inputs.map((input) => input.options)).flatMap((choice) => {
    const picked = rows.filter((row) => choice.every((value, index) => row.values[index]?.includes(value))).length;
    return picked === 1 ? [] : [`choosing ${choice.join(" and ")} picks ${picked} rows`];
  });
  if (errors.length > 0) return { errors };
  return {
    table: { id, title: texts.title, at: offset + (table.position?.start.line ?? 0), header, inputs, rows },
  };
}

/** Every way to choose one value of each list. */
function choices(lists: string[][]): string[][] {
  return lists.reduce<string[][]>(
    (chosen, list) => chosen.flatMap((values) => list.map((value) => [...values, value])),
    [[]],
  );
}

/** The row the values pick; undefined until a value of every column is chosen. */
export function pickedRow(table: PageChoiceTable, chosen: (string | undefined)[]): number | undefined {
  if (chosen.length !== table.inputs.length || chosen.some((value) => value === undefined)) return undefined;
  const index = table.rows.findIndex((row) => chosen.every((value, at) => row.values[at]?.includes(value ?? "")));
  return index === -1 ? undefined : index;
}
