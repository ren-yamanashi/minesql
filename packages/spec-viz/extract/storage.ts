import type { List, RootContent } from "mdast";
import { inlineMarkdown, itemText, parseMarkdown, section } from "./markdown.ts";

export interface StoragePart {
  name: string;
  /** The part's directory, relative to the storage engine's directory (e.g. `003_buffer`). */
  dir: string;
}

/** The parts listed in the 仕様 section of the storage engine's README (`1. name: [dir/](./dir/README.md)`). */
export function storageParts(readme: string): StoragePart[] {
  const nodes = section(parseMarkdown(readme), "仕様") ?? [];
  return nodes.flatMap((node) => {
    if (node.type !== "list" || !node.ordered) return [];
    return node.children.flatMap((item) => {
      const name = /^(.+?):/.exec(itemText(item))?.[1];
      const paragraph = item.children[0];
      const link =
        paragraph?.type === "paragraph" ? paragraph.children.find((child) => child.type === "link") : undefined;
      const dir = link && /^(?:\.\/)?([^/]+)\//.exec(link.url)?.[1];
      return name && dir ? [{ name: name.trim(), dir }] : [];
    });
  });
}

/**
 * What a part's README says it covers: the paragraphs and bullet lists of its 仕様 section before the numbered list
 * of documents, as Markdown.
 */
export function partDescription(readme: string): string {
  const nodes = section(parseMarkdown(readme), "仕様") ?? [];
  const end = nodes.findIndex((node) => node.type === "list" && node.ordered);
  return (end === -1 ? nodes : nodes.slice(0, end)).flatMap(blockText).join("\n");
}

function blockText(node: RootContent): string[] {
  if (node.type === "paragraph") return [inlineMarkdown(node.children)];
  if (node.type === "list") return listLines(node, "");
  return [];
}

/** The items of a bullet list as Markdown lines, nested items indented under their parent. */
function listLines(list: List, indent: string): string[] {
  return list.children.flatMap((item) => [
    `${indent}- ${itemText(item)}`,
    ...item.children.flatMap((child) => (child.type === "list" ? listLines(child, `${indent}  `) : [])),
  ]);
}
