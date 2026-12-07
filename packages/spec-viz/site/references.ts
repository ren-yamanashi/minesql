import type { ListItem, RootContent } from "mdast";
import type { CoverageSection } from "../extract/coverage-sections.ts";

/** A document's list of references: links, each with the lines nested under it that say what it is. */
export interface PageReferences {
  /** The section's id. */
  id: string;
  /** The title of the section's document. */
  document: string;
  /** The section's lists, drawn as the specification writes them. */
  nodes: RootContent[];
}

/**
 * The section as a list of references. Lists why it is not one: a node other than a bullet list, or an item that does
 * not start with a link or has more under it than a list.
 */
export function sectionReferences(
  section: CoverageSection,
  document: string,
): { references: PageReferences } | { errors: string[] } {
  const errors = section.nodes.flatMap((node) => {
    if (node.type !== "list" || node.ordered) return [`a ${node.type} is not a bullet list of links`];
    return node.children.flatMap((item, index) => (isReference(item) ? [] : [`item ${index + 1} is not a link`]));
  });
  if (errors.length > 0) return { errors };
  return { references: { id: section.id, document, nodes: section.nodes } };
}

function isReference(item: ListItem): boolean {
  const [first, ...rest] = item.children;
  const link = first?.type === "paragraph" && first.children[0]?.type === "link";
  return link && rest.every((child) => child.type === "list");
}
