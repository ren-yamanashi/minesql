import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import type { List, RootContent } from "mdast";
import { inlineMarkdown, itemText, parseMarkdown } from "./markdown.ts";
import { documentSections } from "./spec-sections.ts";

/** A section the site has to show: a `##` or `###` heading of a document with the text under it. */
export interface CoverageSection {
  /** `<document>#<heading>`, as documentSections gives it. */
  id: string;
  document: string;
  title: string;
  depth: number;
  /** The line of the heading in its document. */
  line: number;
  /**
   * The nodes under the heading up to its next `##` or `###`: a `####` subsection, its heading included, is a part of
   * its section.
   */
  nodes: RootContent[];
}

/**
 * The `##` and `###` sections of a document that have text of their own, and the ids of those that are headings only
 * (a `##` whose text is all in its `###` subsections). The title (`#`) and the text above the first `##` are not sections.
 */
export function coverageSections(
  markdown: string,
  document: string,
): { sections: CoverageSection[]; headingOnly: string[] } {
  const root = parseMarkdown(markdown);
  const all = documentSections(root, document);
  const headings = root.children.filter((node) => node.type === "heading");
  const lines = headings.map((node) => node.position?.start.line ?? 0);
  const shown = new Map<string, CoverageSection>();
  const owner = new Map<string, string>();
  all.forEach((section, index) => {
    if (section.depth === 2 || section.depth === 3) {
      const line = lines[index] ?? 0;
      shown.set(section.id, { id: section.id, document, title: section.title, depth: section.depth, line, nodes: [] });
      owner.set(section.id, section.id);
    } else if (section.depth > 3 && section.parent) {
      const at = owner.get(section.parent);
      if (at) owner.set(section.id, at);
      const heading = headings[index];
      if (at && heading) shown.get(at)?.nodes.push(heading);
    }
    const at = owner.get(section.id);
    if (at) shown.get(at)?.nodes.push(...section.own);
  });
  const sections = [...shown.values()];
  return {
    sections: sections.filter((section) => section.nodes.length > 0),
    headingOnly: sections.filter((section) => section.nodes.length === 0).map((section) => section.id),
  };
}

/** The sections of every document of the specification, keyed by the document. */
export type SpecSections = Map<string, { sections: CoverageSection[]; headingOnly: string[] }>;

export function specSections(specRoot: string): SpecSections {
  return new Map(
    specDocuments(specRoot).map((document) => [
      document,
      coverageSections(readFileSync(join(specRoot, document), "utf8"), document),
    ]),
  );
}

/** The Markdown documents under the specification's root, relative to it, in the order of their paths. */
export function specDocuments(specRoot: string, dir = ""): string[] {
  return readdirSync(join(specRoot, dir), { withFileTypes: true })
    .flatMap((entry) => {
      const path = dir ? `${dir}/${entry.name}` : entry.name;
      if (entry.isDirectory()) return specDocuments(specRoot, path);
      return entry.name.endsWith(".md") ? [path] : [];
    })
    .sort();
}

/**
 * The group a document is counted in: the module's directory (`002_connection`), a part of the storage engine
 * (`011_storage/004_btree`), or the document itself at the root (`glossary.md`).
 */
export function documentGroup(document: string): string {
  const [first = document, second, third] = document.split("/");
  if (second === undefined) return first;
  return first === "011_storage" && third !== undefined ? `${first}/${second}` : first;
}

/** The text of every item of the bullet and numbered lists among the nodes, nested items included, in the order written. */
export function sectionItems(nodes: RootContent[]): string[] {
  const visit = (list: List): string[] =>
    list.children.flatMap((item) => [
      itemText(item),
      ...item.children.flatMap((child) => (child.type === "list" ? visit(child) : [])),
    ]);
  return nodes.flatMap((node) => (node.type === "list" ? visit(node) : []));
}

/**
 * The one item among `items` that starts with `words`; undefined when none does or more than one does, so that a
 * choice of an item by its first words breaks when the specification adds an item starting with the same words.
 */
export function itemStartingWith(items: string[], words: string): string | undefined {
  const found = items.filter((item) => item.startsWith(words));
  return found.length === 1 ? found[0] : undefined;
}

/**
 * A part of a section the page has to show: a list item (nested ones too), a paragraph, a `####` heading, a table, a
 * mermaid diagram, or any other block. A table is named by its id as sectionTables gives it, a diagram by the id the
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
  const parts: SectionPart[] = [];
  const ids = new Set<string>();
  // Each kind numbers its own ids: a table and a diagram under one heading are both `<id>`.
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
      parts.push({ kind: "table", text: numbered("table", section.id) });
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
 * The one part among `parts` whose text is `words`, or else the one that starts with them; undefined when none does or
 * more than one does.
 */
export function partNamed(parts: SectionPart[], words: string): SectionPart | undefined {
  const texts = parts.filter((part) => part.kind !== "table" && part.kind !== "diagram");
  const exact = texts.filter((part) => part.text === words);
  if (exact.length === 1) return exact[0];
  const found = texts.filter((part) => part.text.startsWith(words));
  return found.length === 1 ? found[0] : undefined;
}
