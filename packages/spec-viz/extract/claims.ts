import { posix } from "node:path";
import type { Heading, ListItem, PhrasingContent, RootContent } from "mdast";
import { sourcePlace } from "../site/claim-sources.ts";
import { inlineMarkdown, parseMarkdown } from "./markdown.ts";
import { documentSections } from "./spec-sections.ts";

/** The title of the section of a reference document that lists the claims of the logical model with their sources. */
export const claimsTitle = "論理モデルの主張とソースの対応";

/** A claim, or a line under one (a note, or links to the sources): its words, and the lines under it. */
export interface ClaimEntry {
  /** The words as the specification writes them, the links to the MySQL source among them. */
  text: PhrasingContent[];
  notes: ClaimEntry[];
}

/** A `###` subsection of the claims: the claims of one document of the logical model, or of one topic. */
export interface ClaimGroup {
  id: string;
  heading: PhrasingContent[];
  /** The document of the specification the heading links to, relative to docs/specification. */
  document?: string;
  claims: ClaimEntry[];
}

/** A part of the section that is not a list of claims, at its line of the document. */
export interface ClaimError {
  /** The id of the section or the subsection it is in. */
  section: string;
  line: number;
  reason: string;
}

export interface DocumentClaims {
  /** The id of the `##` section. */
  id: string;
  /** The paragraphs under the `##` heading, before its subsections. */
  intro: RootContent[];
  /** The subsections read as lists of claims; a subsection with an error is not among them. */
  groups: ClaimGroup[];
  errors: ClaimError[];
}

const lineOf = (node: { position?: { start: { line: number } } | undefined }) => node.position?.start.line ?? 0;

/**
 * The claims of the document's section `## 論理モデルの主張とソースの対応`; undefined when it has none. Each
 * subsection is bullet lists of claims, each item its words and the items nested under it. A link to the web is to be
 * a link to a file of the MySQL source on GitHub.
 */
export function documentClaims(markdown: string, document: string): DocumentClaims | undefined {
  const root = parseMarkdown(markdown);
  const sections = documentSections(root, document);
  const headings = root.children.filter((node): node is Heading => node.type === "heading");
  const start = headings.findIndex((node) => node.depth === 2 && inlineMarkdown(node.children) === claimsTitle);
  const id = sections[start]?.id;
  const heading = headings[start];
  if (id === undefined || heading === undefined) return undefined;
  const errors: ClaimError[] = [];
  const intro: RootContent[] = [];
  const groups: ClaimGroup[] = [];
  for (const node of root.children.slice(root.children.indexOf(heading) + 1)) {
    if (node.type === "heading" && node.depth <= 2) break;
    const open = groups.at(-1);
    if (node.type === "heading" && node.depth === 3) {
      const linked = documentLink(node.children, document);
      const section = sections[headings.indexOf(node)]?.id ?? "";
      groups.push({ id: section, heading: node.children, ...(linked ? { document: linked } : {}), claims: [] });
      continue;
    }
    const found: ClaimError[] = [];
    const fail = (line: number, reason: string) => found.push({ section: open?.id ?? id, line, reason });
    if (!open) {
      if (node.type === "paragraph") intro.push(node);
      else fail(lineOf(node), `a ${node.type} is not a paragraph before the subsections`);
    } else if (node.type === "list" && !node.ordered) {
      open.claims.push(...node.children.flatMap((item) => itemEntry(item, fail) ?? []));
    } else {
      fail(lineOf(node), `${nodeName(node)} is not a bullet list of claims`);
    }
    errors.push(...found);
  }
  const failed = new Set(errors.map((error) => error.section));
  return { id, intro, groups: groups.filter((group) => !failed.has(group.id)), errors };
}

function nodeName(node: RootContent): string {
  if (node.type === "heading") return `a heading of level ${node.depth}`;
  if (node.type === "list") return "a numbered list";
  return `a ${node.type}`;
}

/** The item with the items nested under it; undefined when it cannot be read (`fail` is told why). */
function itemEntry(item: ListItem, fail: (line: number, reason: string) => void): ClaimEntry | undefined {
  const [first, ...rest] = item.children;
  if (first?.type !== "paragraph") {
    fail(lineOf(item), "an item does not start with words");
    return undefined;
  }
  let read = true;
  for (const url of webLinks(first.children)) {
    if (sourcePlace(url)) continue;
    fail(lineOf(first), `the link ${url} is not to a file of the MySQL source on GitHub`);
    read = false;
  }
  const notes = rest.flatMap((child) => {
    if (child.type === "list" && !child.ordered) return child.children.map((nested) => itemEntry(nested, fail));
    fail(lineOf(child), `${nodeName(child)} is in an item`);
    return [undefined];
  });
  if (!read || notes.includes(undefined)) return undefined;
  return { text: first.children, notes: notes.filter((note) => note !== undefined) };
}

function webLinks(nodes: PhrasingContent[]): string[] {
  return nodes.flatMap((node) => {
    if (node.type === "link" && /^[a-z]+:/i.test(node.url)) return [node.url];
    return "children" in node ? webLinks(node.children as PhrasingContent[]) : [];
  });
}

/** The document of the specification the first link of the heading goes to, relative to docs/specification. */
function documentLink(heading: PhrasingContent[], document: string): string | undefined {
  const link = heading.find((node) => node.type === "link");
  if (link?.type !== "link" || /^[a-z]+:/i.test(link.url)) return undefined;
  const path = link.url.split("#")[0] ?? "";
  return path.endsWith(".md") ? posix.normalize(posix.join(posix.dirname(document), path)) : undefined;
}
