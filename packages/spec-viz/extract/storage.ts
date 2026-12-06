import type { List, RootContent } from "mdast";
import { findByLabel } from "./labels.ts";
import { inlineMarkdown, itemText, mermaidBlocks, parseMarkdown, section, subsections } from "./markdown.ts";
import type { TitledFlowchart } from "./types.ts";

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

/** The first mermaid block of each subsection of the 部品の関連 section of the storage engine's README, by heading. */
export function partRelationSources(readme: string): { title: string; mermaid: string }[] {
  const nodes = section(parseMarkdown(readme), "部品の関連") ?? [];
  return subsections(nodes).flatMap(({ title, nodes: body }) => {
    const mermaid = mermaidBlocks(body)[0];
    return mermaid ? [{ title, mermaid }] : [];
  });
}

/** The vertices of the diagrams that name no listed part, and the listed parts that no diagram draws. */
export function partDiagramErrors(parts: { name: string }[], diagrams: TitledFlowchart[]): string[] {
  const vertices = diagrams.flatMap(({ title, flowchart }) => flowchart.vertices.map((vertex) => ({ title, vertex })));
  const drawn = vertices.map(({ vertex }) => ({ name: vertex.label }));
  return [
    ...vertices
      .filter(({ vertex }) => !findByLabel(parts, vertex.label))
      .map(({ title, vertex }) => `${title}: the vertex ${vertex.id} '${vertex.label}' is not a listed part`),
    ...parts
      .filter((part) => !findByLabel(drawn, part.name))
      .map((part) => `the part '${part.name}' is in no diagram of the parts`),
  ];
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
