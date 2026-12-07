import type { List, ListItem, PhrasingContent, Root, RootContent, TableCell } from "mdast";
import { fromMarkdown } from "mdast-util-from-markdown";
import { gfmFromMarkdown } from "mdast-util-gfm";
import { gfm } from "micromark-extension-gfm";

/** The Markdown syntax tree, with the GitHub extensions the specification uses (tables). */
export function parseMarkdown(markdown: string): Root {
  return fromMarkdown(markdown, { extensions: [gfm()], mdastExtensions: [gfmFromMarkdown()] });
}

/** The nodes after the heading `## <title>`, up to the next heading of level 2 or higher. */
export function section(root: Root, title: string): RootContent[] | undefined {
  const start = root.children.findIndex(
    (node) => node.type === "heading" && node.depth === 2 && inlineMarkdown(node.children) === title,
  );
  if (start === -1) return undefined;
  const rest = root.children.slice(start + 1);
  const end = rest.findIndex((node) => node.type === "heading" && node.depth <= 2);
  return end === -1 ? rest : rest.slice(0, end);
}

/** The text of the document's first heading of level 1; undefined when it has none. */
export function documentTitle(markdown: string): string | undefined {
  const heading = parseMarkdown(markdown).children.find((node) => node.type === "heading" && node.depth === 1);
  return heading?.type === "heading" ? inlineMarkdown(heading.children) : undefined;
}

/** The nodes before the first subsection (`###`) of a section. */
export function beforeSubsections(nodes: RootContent[]): RootContent[] {
  const end = nodes.findIndex((node) => node.type === "heading" && node.depth === 3);
  return end === -1 ? nodes : nodes.slice(0, end);
}

/** The subsections (`###`) of a section: each heading's text and the nodes up to the next heading of level 3 or higher. */
export function subsections(nodes: RootContent[]): { title: string; nodes: RootContent[] }[] {
  return nodes.flatMap((node, index) => {
    if (node.type !== "heading" || node.depth !== 3) return [];
    const rest = nodes.slice(index + 1);
    const end = rest.findIndex((next) => next.type === "heading" && next.depth <= 3);
    return [{ title: inlineMarkdown(node.children), nodes: end === -1 ? rest : rest.slice(0, end) }];
  });
}

/** The sources of the ```mermaid blocks. */
export function mermaidBlocks(nodes: RootContent[]): string[] {
  return nodes.flatMap((node) => (node.type === "code" && node.lang === "mermaid" ? [node.value] : []));
}

export interface NamedItem {
  name: string;
  description: string;
}

/**
 * The items of the top-level bullet lists whose text has the form `name: description` (split at the first colon).
 * Nested items are not read.
 */
export function topLevelItems(nodes: RootContent[]): NamedItem[] {
  return nodes
    .filter((node): node is List => node.type === "list" && !node.ordered)
    .flatMap((list) => list.children)
    .flatMap((item) => {
      const match = /^(.+?): (.+)$/s.exec(itemText(item));
      return match?.[1] && match[2] ? [{ name: match[1].trim(), description: match[2].trim() }] : [];
    });
}

/** The text of the first paragraph of a list item. */
export function itemText(item: ListItem): string {
  const paragraph = item.children[0];
  return paragraph?.type === "paragraph" ? inlineMarkdown(paragraph.children) : "";
}

/**
 * Inline content as Markdown that reads on its own in a tooltip: links become their text, code spans keep their
 * backticks and line breaks (`<br/>`) become newlines.
 */
export function inlineMarkdown(nodes: PhrasingContent[]): string {
  return nodes.map(inlineNode).join("");
}

function inlineNode(node: PhrasingContent): string {
  switch (node.type) {
    case "text":
      return node.value;
    case "inlineCode":
      return `\`${node.value}\``;
    case "html":
      return /^<br\s*\/?>$/i.test(node.value) ? "\n" : node.value;
    case "break":
      return "\n";
    default:
      return "children" in node ? inlineMarkdown(node.children) : "";
  }
}

/** The body rows of the first table among the nodes (the header row excluded). */
export function tableRows(nodes: RootContent[]): TableCell[][] {
  const table = nodes.find((node) => node.type === "table");
  return table ? table.children.slice(1).map((row) => row.children) : [];
}
