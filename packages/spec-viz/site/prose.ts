import type { RootContent } from "mdast";
import type { CoverageSection } from "../extract/coverage-sections.ts";
import { withoutPositions } from "./spec-tables.ts";

/** A section of the specification shown as written, under its heading. */
export interface PageProse {
  /** The section's id. */
  id: string;
  title: string;
  /** Orders the page's drawings as the documents write them: the line of the section's heading. */
  at: number;
  /** The section's text, its `####` subsections included. */
  nodes: RootContent[];
}

/**
 * The sections the page's texts name (`ids`) as the page shows them. Lists why one cannot be: a section the page's
 * documents do not have, and a section with a mermaid diagram, which the page draws among its diagrams.
 */
export function pageProse(
  ids: string[] | undefined,
  sections: { section: CoverageSection; offset: number }[],
  where: string,
): { prose: PageProse[]; errors: string[] } {
  const errors: string[] = [];
  const prose = (ids ?? []).flatMap((id): PageProse[] => {
    const found = sections.find(({ section }) => section.id === id);
    if (!found) {
      errors.push(`${where} prose: ${id} is not a section of the page's documents`);
      return [];
    }
    const { section, offset } = found;
    if (section.nodes.some((node) => node.type === "code" && node.lang === "mermaid")) {
      errors.push(`${where} prose: ${id} has a diagram, drawn among the page's diagrams and not as text`);
      return [];
    }
    return [{ id, title: section.title, at: offset + section.line, nodes: withoutPositions(section.nodes) }];
  });
  return { prose, errors };
}
