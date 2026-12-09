import type { BandTexts, MatrixTexts } from "../c4/texts-yaml-parts.ts";
import { cellText, isByteHeader, readFields } from "../extract/byte-tables.ts";
import { type CoverageSection, sectionItems, type SpecSections } from "../extract/coverage-sections.ts";
import { parseMarkdown } from "../extract/markdown.ts";
import type { ModelDiagram } from "../extract/models.ts";
import { partStarting } from "../extract/part-lines.ts";
import type { LayoutTable } from "./layouts.ts";
import { findSection } from "./section-coverage.ts";

/** A cell of a matrix: its text, and whether it says the row and the column go together. */
export interface MatrixValue {
  text: string;
  kind: "yes" | "no";
}

/** A row of a matrix: the cells before the columns in groups (Markdown), its values, and the item it is marked with. */
export interface MatrixRow {
  heads: string[];
  values: MatrixValue[];
  /** The item of the specification about the row, with the items nested in it (Markdown). */
  mark?: string[];
}

/** A table of models/ drawn as a matrix: its columns under the groups they are in. */
export interface PageMatrix {
  id: string;
  title: string;
  at: number;
  /** The headers of the columns before the groups. */
  heads: string[];
  groups: { name: string; columns: string[] }[];
  rows: MatrixRow[];
}

/** A byte table drawn as a band among the page's diagrams. */
export interface PageByteBand {
  id: string;
  at: number;
  table: LayoutTable;
  /** Marks a byte table of the page's own, which a page of byte tables draws as a band (see site/layouts.ts). */
  own?: true;
}

/** The header and the rows of the one table of a model, as Markdown. */
function tableCells(model: ModelDiagram): { header: string[]; rows: string[][] } {
  const [table] = parseMarkdown(model.source).children;
  if (table?.type !== "table") return { header: [], rows: [] };
  const [header = [], ...rows] = table.children.map((row) => row.children.map(cellText));
  return { header, rows };
}

/**
 * A table of models/ as a matrix, as its texts say, or why it cannot be: a column in no group or in more than one, the
 * groups not in the order of the columns, a value the texts do not say, and a marked row the table does not have or
 * whose item the sections the model is drawn from do not have.
 */
export function modelMatrix(
  model: ModelDiagram,
  texts: MatrixTexts,
  at: number,
  spec: SpecSections,
): PageMatrix | { errors: string[] } {
  const { header, rows } = tableCells(model);
  const grouped = Object.values(texts.groups).flat();
  const first = header.findIndex((column) => grouped.includes(column));
  const heads = first === -1 ? header : header.slice(0, first);
  const errors = [
    ...grouped
      .filter((column, index) => grouped.indexOf(column) !== index)
      .map((column) => `${column} is in more than one group`),
    ...(header.slice(heads.length).join("\n") === grouped.join("\n")
      ? []
      : [`the groups ${grouped.join(", ")} are not the columns after ${heads.join(", ")}`]),
  ];
  const sections = model.from.flatMap((id) => findSection(spec, id) ?? []);
  const matrixRows = rows.map((row): MatrixRow => {
    const key = row[0] ?? "";
    const values = row.slice(heads.length).map((text) => {
      const kind = texts.values[text];
      if (!kind) errors.push(`the value ${text} of ${key} is not in values`);
      return { text, kind: kind ?? "no" };
    });
    const words = texts.marks[key];
    if (words === undefined) return { heads: row.slice(0, heads.length), values };
    const found = sections.flatMap((section) => {
      const item = markedItem(section, words);
      return item ? [item] : [];
    });
    if (found.length !== 1) errors.push(`no one item of the sections starts with ${words}`);
    return { heads: row.slice(0, heads.length), values, ...(found[0] ? { mark: found[0] } : {}) };
  });
  const keys = rows.map((row) => row[0] ?? "");
  errors.push(
    ...Object.keys(texts.marks)
      .filter((key) => !keys.includes(key))
      .map((key) => `no row ${key} to mark`),
  );
  if (errors.length > 0) return { errors };
  const groups = Object.entries(texts.groups).map(([name, columns]) => ({ name, columns }));
  return { id: model.id, title: texts.title, at, heads, groups, rows: matrixRows };
}

function markedItem(section: CoverageSection, words: string): string[] | undefined {
  const part = partStarting(section, words);
  if (!part?.item) return undefined;
  return [part.text, ...sectionItems(part.item.children.slice(1))];
}

/** A table of models/ as a band, titled by its texts, or why it cannot be: it is not a byte table. */
export function modelBand(model: ModelDiagram, title: string, at: number): PageByteBand | { errors: string[] } {
  const { header, rows } = tableCells(model);
  if (!isByteHeader(header)) return { errors: ["not a byte table (欄, 大きさ, 意味)"] };
  const fields = readFields(header, rows, true);
  if (typeof fields === "string") return { errors: [fields] };
  return {
    id: model.id,
    at,
    table: {
      id: model.id,
      title,
      fields: fields.map((field) => ({
        ...field,
        ...(/^\d+$/.test(field.size) ? { bytes: Number(field.size) } : {}),
      })),
    },
  };
}

/**
 * A byte table of another page as it draws it (`borrowed`), placed at a part of a section of this page, one the page
 * draws from (`drawsFrom`).
 */
export function borrowedBand(
  id: string,
  texts: Extract<BandTexts, { in: string }>,
  borrowed: LayoutTable | undefined,
  spec: SpecSections,
  lines: { offset: (document: string) => number; drawsFrom: (section: string) => boolean },
): PageByteBand | { errors: string[] } {
  if (!borrowed) return { errors: ["not a byte table of a page"] };
  const section = lines.drawsFrom(texts.in) ? findSection(spec, texts.in) : undefined;
  if (!section) return { errors: [`${texts.in} is not a section of the page's documents`] };
  const part = partStarting(section, texts.at);
  if (!part) return { errors: [`no one part of ${texts.in} starts with ${texts.at}`] };
  return { id, at: lines.offset(section.document) + part.line, table: borrowed };
}

/**
 * The page's matrices and byte tables drawn as bands: its tables of models/ (`models`), each drawn as its texts say,
 * and the byte tables of other pages its texts place on it (`borrow` finds them) in a section the page draws from
 * (`drawsFrom`). A title of `bands` for no table of models/ is a band diagram's (see plugins/page-bands.ts). Throws,
 * listing every mismatch: a table of models/ with no texts or with texts of both kinds, a matrix for a table the page
 * does not have, and the reasons each one cannot be drawn.
 */
export function pageModelTables(
  models: ModelDiagram[],
  texts: { matrices?: Record<string, MatrixTexts>; bands?: Record<string, BandTexts> },
  spec: SpecSections,
  lines: {
    offset: (document: string) => number;
    at: (model: ModelDiagram) => number | string;
    drawsFrom: (section: string) => boolean;
  },
  borrow: (id: string) => LayoutTable | undefined,
  where: string,
): { matrices: PageMatrix[]; bands: PageByteBand[] } {
  const errors: string[] = [];
  const tables = models.filter((model) => model.kind === "table");
  const matrices: PageMatrix[] = [];
  const bands: PageByteBand[] = [];
  const add = <T>(id: string, made: T | { errors: string[] }, to: T[]) => {
    if (typeof made === "object" && made !== null && "errors" in made) {
      errors.push(...made.errors.map((error) => `${where} ${id}: ${error}`));
    } else to.push(made);
  };
  for (const model of tables) {
    const matrix = texts.matrices?.[model.id];
    const band = texts.bands?.[model.id];
    const at = lines.at(model);
    if (typeof at === "string") errors.push(at);
    else if (matrix && band) errors.push(`${where} ${model.id}: in both matrices and bands`);
    else if (matrix) add(model.id, modelMatrix(model, matrix, at, spec), matrices);
    else if (typeof band === "string") add(model.id, modelBand(model, band, at), bands);
    else errors.push(`${where} ${model.id}: a table of models/ in neither matrices nor bands`);
  }
  const ids = tables.map((model) => model.id);
  errors.push(
    ...Object.keys(texts.matrices ?? {})
      .filter((id) => !ids.includes(id))
      .map((id) => `${where} matrices: ${id} is not a table of models/ of the page`),
  );
  for (const [id, band] of Object.entries(texts.bands ?? {})) {
    if (typeof band !== "string") add(id, borrowedBand(id, band, borrow(id), spec, lines), bands);
  }
  if (errors.length > 0) throw new Error(`the texts do not match the models:\n${errors.join("\n")}`);
  return { matrices, bands };
}
