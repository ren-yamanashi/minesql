import { byteTableIds } from "./byte-tables.ts";
import { parseMarkdown } from "./markdown.ts";
import { documentSections } from "./spec-sections.ts";

/**
 * A heading of a document under its title (`##`, `###`, `####` …): the section that holds the text and the drawings up
 * to the next one.
 */
export interface HeadingSection {
  /** `<document>#<heading>`, as documentSections gives it. */
  id: string;
  depth: number;
  /** The line of the heading in its document. */
  line: number;
}

/** The headings of the document but its title (`#`), in the order written. */
export function headingSections(markdown: string, document: string): HeadingSection[] {
  const root = parseMarkdown(markdown);
  const lines = root.children.flatMap((node) => (node.type === "heading" ? [node.position?.start.line ?? 0] : []));
  return documentSections(root, document).flatMap((section, index) =>
    section.depth >= 2 ? [{ id: section.id, depth: section.depth, line: lines[index] ?? 0 }] : [],
  );
}

/** The text of a document above its first `##` heading, which no section holds: `<document>#`. */
export const topOf = (document: string): string => `${document}#`;

/** The section a line of the document is in: the last heading at or above it, or the text above the first one. */
export function sectionAt(headings: HeadingSection[], document: string, line: number): string {
  return headings.findLast((heading) => heading.line <= line)?.id ?? topOf(document);
}

/** The section and the sections under it: a `##` holds the `###` up to the next `##`. */
export function withSubsections(headings: HeadingSection[], id: string): string[] {
  const at = headings.findIndex((heading) => heading.id === id);
  const heading = headings[at];
  if (!heading) return [];
  const rest = headings.slice(at + 1);
  const end = rest.findIndex((next) => next.depth <= heading.depth);
  return [id, ...(end === -1 ? rest : rest.slice(0, end)).map((next) => next.id)];
}

/** The section each byte table of the document is in, keyed by the table's id (see documentTables). */
export function byteTableSections(markdown: string, document: string): Map<string, string> {
  const root = parseMarkdown(markdown);
  const headings = headingSections(markdown, document);
  return new Map(
    [...byteTableIds(root, document)].map(([table, id]) => [
      id,
      sectionAt(headings, document, table.position?.start.line ?? 0),
    ]),
  );
}

/** The line each byte table of the document starts at, keyed by the table's id (see documentTables). */
export function byteTableLines(markdown: string, document: string): Map<string, number> {
  return new Map(
    [...byteTableIds(parseMarkdown(markdown), document)].map(([table, id]) => [id, table.position?.start.line ?? 0]),
  );
}
