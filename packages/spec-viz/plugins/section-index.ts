import { existsSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { isByteHeader, cellText } from "../extract/byte-tables.ts";
import { parseMarkdown } from "../extract/markdown.ts";
import type { ModelDiagram } from "../extract/models.ts";
import {
  byteTableLines,
  byteTableSections,
  type HeadingSection,
  headingSections,
  sectionAt,
  topOf,
} from "../extract/section-lines.ts";
import type { ModelPlace } from "./page-scopes.ts";

/** The headings under the title of the documents of the specification, and the section each byte table is in. */
export interface SectionIndex {
  headings: (document: string) => HeadingSection[];
  /** The section of a byte table of the specification, by its id (`<document>#<n>`). */
  tableSection: (table: string) => string;
  /** Whether the specification has the byte table. */
  hasTable: (table: string) => boolean;
  /** Whether a byte table of the specification is in the section (without those under it). */
  holdsTable: (section: string) => boolean;
  /** The section a line of a document is in (see sectionAt). */
  sectionAt: (document: string, line: number) => string;
  /** The line a byte table of the specification starts at in its document, by its id; 0 when it has no such table. */
  tableLine: (table: string) => number;
}

/** The index of the documents under `specRoot`, each read the first time it is asked for. */
export function sectionIndex(specRoot: string): SectionIndex {
  const read = new Map<
    string,
    { headings: HeadingSection[]; tables: Map<string, string>; lines: Map<string, number> }
  >();
  const of = (document: string) => {
    const found = read.get(document);
    if (found) return found;
    const path = join(specRoot, document);
    const markdown = existsSync(path) ? readFileSync(path, "utf8") : "";
    const made = {
      headings: headingSections(markdown, document),
      tables: byteTableSections(markdown, document),
      lines: byteTableLines(markdown, document),
    };
    read.set(document, made);
    return made;
  };
  const documentOf = (id: string) => id.slice(0, id.indexOf("#"));
  return {
    headings: (document) => of(document).headings,
    tableSection: (table) => of(documentOf(table)).tables.get(table) ?? topOf(documentOf(table)),
    hasTable: (table) => of(documentOf(table)).tables.has(table),
    holdsTable: (section) => [...of(documentOf(section)).tables.values()].includes(section),
    sectionAt: (document, line) => sectionAt(of(document).headings, document, line),
    tableLine: (table) => of(documentOf(table)).lines.get(table) ?? 0,
  };
}

/**
 * Where a model of models/ goes (see ModelPlace): a table whose header is that of a byte table is a byte table, and a
 * band goes with the byte tables of the specification its rows draw.
 */
export function modelPlace(model: ModelDiagram, index: SectionIndex): ModelPlace {
  const [table] = model.kind === "table" ? parseMarkdown(model.source).children : [];
  const header = table?.type === "table" ? (table.children[0]?.children ?? []).map(cellText) : [];
  const rows = [...(model.band?.rows ?? []), ...(model.band?.examples ?? []).flatMap((example) => example.rows ?? [])];
  return {
    model: model.id,
    module: model.module,
    section: model.from[0] ?? "",
    byteTable: isByteHeader(header),
    tableSections: rows.flatMap((row) => (row.table === undefined ? [] : [index.tableSection(row.table)])),
  };
}
