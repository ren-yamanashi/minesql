import type { RootContent } from "mdast";
import type { CoverageSection } from "./coverage-sections.ts";
import { oneStarting } from "./first-words.ts";
import { inlineMarkdown, itemText } from "./markdown.ts";

/**
 * A part of a section the page has to show: a list item (nested ones too), a paragraph, a `####` heading, a table, a
 * mermaid diagram, or any other block. A table is named by its id (see tableNames), a diagram by the id the
 * extraction of its kind gives it (`<document>#<the heading above>`, numbered for the second of a kind under one heading).
 */
export interface SectionPart {
  kind: "item" | "paragraph" | "heading" | "table" | "diagram" | "other";
  /** The text (Markdown) of an item, a paragraph, a heading or another block; the id of a table or a diagram. */
  text: string;
  /** The kind of a diagram, as the first word of its mermaid source (`flowchart`, `sequenceDiagram`). */
  diagram?: string;
  /** How many items a nested item is in; left out for an item of a list at the top and for the other parts. */
  depth?: number;
}

/** The parts of the section in the order written. */
export function sectionParts(section: CoverageSection): SectionPart[] {
  const parts = partsOf(section);
  const name = tableNames(parts, section.id);
  let tables = 0;
  return parts.map((part) => (part.kind === "table" ? { ...part, text: name(tables++) } : part));
}

/**
 * The ids of the tables of a section, by their place among its tables from 0: `<section>`, `<section> 2` and so on,
 * or `<section> table`, `<section> table 2` and so on in a section with a diagram whose id is `<section>` (a diagram
 * above the section's first `####` heading), so that the table and the diagram are told apart.
 */
export function tableNames(parts: SectionPart[], section: string): (index: number) => string {
  const shared = parts.some((part) => part.kind === "diagram" && part.text === section);
  const base = shared ? `${section} table` : section;
  return (index) => (index === 0 ? base : `${base} ${index + 1}`);
}

function partsOf(section: CoverageSection): SectionPart[] {
  const parts: SectionPart[] = [];
  const ids = new Set<string>();
  // Each kind of diagram numbers its own ids: a sequence diagram and a flowchart under one heading are both `<id>`.
  const numbered = (kind: string, base: string) => {
    let id = base;
    for (let count = 2; ids.has(`${kind} ${id}`); count++) id = `${base} ${count}`;
    ids.add(`${kind} ${id}`);
    return id;
  };
  let heading = section.title;
  const visit = (node: RootContent, depth: number) => {
    if (node.type === "list") {
      for (const item of node.children) {
        parts.push({ kind: "item", text: itemText(item), ...(depth > 0 ? { depth } : {}) });
        item.children.slice(1).forEach((child) => visit(child, depth + 1));
      }
    } else if (node.type === "paragraph") {
      parts.push({ kind: "paragraph", text: inlineMarkdown(node.children) });
    } else if (node.type === "heading") {
      heading = inlineMarkdown(node.children);
      parts.push({ kind: "heading", text: heading });
    } else if (node.type === "table") {
      // Named once the section's diagrams are known (see tableNames).
      parts.push({ kind: "table", text: "" });
    } else if (node.type === "code" && node.lang === "mermaid" && depth === 0) {
      const first = /^\s*([\w-]+)/.exec(node.value)?.[1] ?? "";
      const diagram = first === "graph" ? "flowchart" : first.replace(/-v2$/, "");
      parts.push({ kind: "diagram", text: numbered(diagram, `${section.document}#${heading}`), diagram });
    } else if (node.type !== "thematicBreak") {
      parts.push({ kind: "other", text: "value" in node ? String(node.value) : node.type });
    }
  };
  section.nodes.forEach((node) => visit(node, 0));
  return parts;
}

/**
 * The one part among `parts` (but the tables and the diagrams) whose text is `words`, or else the one that starts with
 * them, or the n-th of them for `<words> @<n>` (see first-words.ts); undefined when none does or more than one does.
 */
export function partNamed(parts: SectionPart[], words: string): SectionPart | undefined {
  const texts = parts.filter((part) => part.kind !== "table" && part.kind !== "diagram");
  return oneStarting(texts, words, (part) => part.text);
}
