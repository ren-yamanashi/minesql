import type { Code, Root, RootContent } from "mdast";
import { inlineMarkdown } from "./markdown.ts";

/** A section of a document: a heading and the nodes under it up to its first subsection. */
export interface SpecSection {
  /** `<document>#<heading>`, with ` 2`, ` 3`… after a heading the document repeats. */
  id: string;
  document: string;
  title: string;
  depth: number;
  /** The nodes after the heading up to the next heading of any level. */
  own: RootContent[];
  /** The ids of the subsections (the next headings one level deeper, up to the next heading of this level or higher). */
  children: string[];
  /** The section this one is a subsection of; undefined for a document's title and its top sections. */
  parent?: string;
}

/** The sections of a document's tree, in the order written. */
export function documentSections(root: Root, document: string): SpecSection[] {
  const sections: SpecSection[] = [];
  const ids = new Set<string>();
  const open: SpecSection[] = [];
  for (const node of root.children) {
    if (node.type !== "heading") {
      open.at(-1)?.own.push(node);
      continue;
    }
    while ((open.at(-1)?.depth ?? 0) >= node.depth) open.pop();
    const title = inlineMarkdown(node.children);
    const base = `${document}#${title}`;
    let id = base;
    for (let count = 2; ids.has(id); count++) id = `${base} ${count}`;
    ids.add(id);
    const parent = open.at(-1);
    const section: SpecSection = {
      id,
      document,
      title,
      depth: node.depth,
      own: [],
      children: [],
      ...(parent && parent.depth > 1 ? { parent: parent.id } : {}),
    };
    if (parent && parent.depth > 1) parent.children.push(id);
    sections.push(section);
    open.push(section);
  }
  return sections;
}

/**
 * The anchor a Markdown renderer gives the heading `title` (`#メッセージのやり取りの規則`): lower case, without the
 * punctuation, spaces as hyphens.
 */
export function headingSlug(title: string): string {
  return title
    .toLowerCase()
    .replace(/`/g, "")
    .replace(/[^\p{L}\p{N}\p{M} _-]/gu, "")
    .replace(/ /g, "-");
}

/**
 * The id of each sequence diagram and classDiagram of the tree, as `documentSequences` and `documentClassDiagrams`
 * give it: `<document>#<the heading above>`, numbered when a heading has more than one of a kind.
 */
export function diagramIds(root: Root, document: string): Map<Code, string> {
  const found = new Map<Code, string>();
  const used = { sequenceDiagram: new Set<string>(), classDiagram: new Set<string>() };
  let title = "";
  for (const node of root.children) {
    if (node.type === "heading") title = inlineMarkdown(node.children);
    if (node.type !== "code" || node.lang !== "mermaid") continue;
    const kind = /^\s*(sequenceDiagram|classDiagram)\b/.exec(node.value)?.[1] as keyof typeof used | undefined;
    if (!kind) continue;
    const base = `${document}#${title}`;
    let id = base;
    for (let count = 2; used[kind].has(id); count++) id = `${base} ${count}`;
    used[kind].add(id);
    found.set(node, id);
  }
  return found;
}
