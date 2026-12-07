import type { PhrasingContent, RootContent } from "mdast";
import type { ByteTable } from "../extract/byte-tables.ts";
import type { ShownDocument } from "../extract/relation-spec.ts";
import { headingSlug, type SpecSection } from "../extract/spec-sections.ts";
import type { LayoutTable } from "./layouts.ts";
import type { PageRanges } from "./ranges.ts";
import type { PageSequence } from "./sequences.ts";

/**
 * A piece of a section of the specification as the page draws it: Markdown as it is (its links to the specification's
 * headings as `section:<id>`), a subsection's heading, a sequence diagram on a stage, a flowchart or classDiagram
 * drawn by mermaid, a byte table as a band, or a drawing of ranges of models/ under the heading of its section.
 */
export type SpecBlock =
  | { kind: "markdown"; node: RootContent }
  | { kind: "heading"; id: string; depth: number; children: PhrasingContent[]; anchor: string }
  | { kind: "sequence"; sequence: PageSequence }
  | { kind: "diagram"; source: string; classDiagram: boolean }
  | { kind: "band"; table: LayoutTable }
  | { kind: "ranges"; ranges: PageRanges };

/** What the blocks of the sections are made from. */
export interface BlockSource {
  documents: Map<string, ShownDocument>;
  sections: Map<string, SpecSection>;
  /** The sequence diagrams as the page plays them, keyed by id. */
  sequences: Map<string, PageSequence>;
  /** The sections the page shows in places of their own, left out of the section they are a subsection of. */
  elsewhere: Set<string>;
}

/** The id of the page's element for the section `id`. */
export function anchorOf(id: string): string {
  return `spec-${headingSlug(id.replace(/^.*\//, "").replace(/\.md#/, "-"))}`;
}

/**
 * The blocks of the section `id` (its subsections included, but for those shown elsewhere), and the ids of the
 * sections they show: `id` and those subsections. The subsections' headings are `depth` levels below the section's.
 */
export function sectionBlocks(id: string, source: BlockSource, depth = 1): { blocks: SpecBlock[]; shown: string[] } {
  const section = source.sections.get(id);
  const document = section && source.documents.get(section.document);
  if (!section || !document) return { blocks: [], shown: [] };
  const blocks = section.own.flatMap((node) => nodeBlocks(node, document, source));
  const shown = [id];
  for (const child of section.children) {
    const sub = source.sections.get(child);
    if (!sub || source.elsewhere.has(child)) continue;
    const inner = sectionBlocks(child, source, depth + 1);
    blocks.push({
      kind: "heading",
      id: child,
      depth,
      children: [{ type: "text", value: sub.title }],
      anchor: anchorOf(child),
    });
    blocks.push(...inner.blocks);
    shown.push(...inner.shown);
  }
  return { blocks, shown };
}

/** The blocks of the nodes of a section (not its subsections). */
export function nodeBlocks(node: RootContent, document: ShownDocument, source: BlockSource): SpecBlock[] {
  if (node.type === "code" && node.lang === "mermaid") {
    const id = /^\s*sequenceDiagram\b/.test(node.value) ? document.diagrams.get(node) : undefined;
    const sequence = id === undefined ? undefined : source.sequences.get(id);
    if (sequence) return [{ kind: "sequence", sequence }];
    return [{ kind: "diagram", source: node.value, classDiagram: /^\s*classDiagram\b/.test(node.value) }];
  }
  if (node.type === "table") {
    const table = document.tables.get(node);
    if (table) return [{ kind: "band", table: bandOf(table) }];
  }
  return [{ kind: "markdown", node: plain(node, document) as RootContent }];
}

/** A byte table of the specification as a band, the meaning of each field as the specification writes it. The band draws a name as text, without the backticks of a code span. */
export function bandOf(table: ByteTable): LayoutTable {
  return {
    id: table.id,
    title: table.title,
    fields: table.fields.map((field) => {
      const bytes = /^\d+$/.test(field.size) ? Number(field.size) : undefined;
      return {
        name: field.name.replace(/`/g, ""),
        ...(field.offset === undefined ? {} : { offset: field.offset }),
        size: field.size,
        ...(bytes === undefined ? {} : { bytes }),
        meaning: field.meaning,
      };
    }),
  };
}

/**
 * The node without its positions, its links resolved: a link to a heading of the document (`#<anchor>`) links to the
 * section (`section:<id>`), a link to the web stays, and any other link (to a file) is its text alone (empty url).
 */
function plain(node: unknown, document: ShownDocument): unknown {
  if (Array.isArray(node)) return node.map((child) => plain(child, document));
  if (typeof node !== "object" || node === null) return node;
  const entries = Object.entries(node).filter(([key]) => key !== "position");
  const copied = Object.fromEntries(entries.map(([key, value]) => [key, plain(value, document)]));
  if (copied["type"] !== "link" || typeof copied["url"] !== "string") return copied;
  return { ...copied, url: linkTarget(copied["url"], document) };
}

function linkTarget(url: string, document: ShownDocument): string {
  if (/^https?:\/\//.test(url)) return url;
  if (!url.startsWith("#")) return "";
  const slug = decodeURIComponent(url.slice(1));
  const target = document.sections.find((section) => headingSlug(section.title) === slug);
  return target ? `section:${target.id}` : "";
}
