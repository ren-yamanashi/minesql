import { type CoverageSection, itemStartingWith, sectionItems } from "../extract/coverage-sections.ts";
import { parseLinkModel } from "../extract/link-model.ts";
import type { ModelDiagram } from "../extract/models.ts";
import { type LinkLayout, linkLayout, type PlacedLine } from "./link-layout.ts";

/** A line of a drawing of links as the page draws it: its label is the item of the specification written on it (Markdown). */
export type PageLinkLine = PlacedLine & { label?: string };

/** A drawing of links of models/ as the page draws it (see site/link-layout.ts). */
export interface PageLinks extends Omit<LinkLayout, "lines"> {
  id: string;
  title: string;
  /** Orders the page's diagrams and tables as the documents write them. */
  at: number;
  titles: { left?: string; right?: string };
  lines: PageLinkLine[];
}

/** A section of the module's documents, `offset` lines after the start of the first of them. */
export interface PlacedSection {
  section: CoverageSection;
  offset: number;
}

/**
 * The drawings of links of the module's models (`kind: links`), each with its title of `titles` (keyed by the model's
 * file), placed at the heading of the first section it is drawn from. Lists every mismatch: a model without a title or
 * a title of no such model, a section the module's documents do not have, a model that cannot be read, the words of a
 * label that name no one item of its sections, and a label on a line that does not run along a row.
 */
export function moduleLinks(
  models: ModelDiagram[],
  titles: Record<string, string> | undefined,
  sections: PlacedSection[],
  where: string,
): { links: PageLinks[]; errors: string[] } {
  const own = models.filter((model) => model.kind === "links");
  const errors = Object.keys(titles ?? {})
    .filter((id) => !own.some((model) => model.id === id))
    .map((id) => `${where} links: ${id} is not a model of links`);
  const links = own.flatMap((model) => {
    const title = titles?.[model.id];
    const at = `${where} links ${model.id}`;
    if (title === undefined) return fail(errors, `${where} links: no title for ${model.id}`);
    const from = model.from.map((id) => sections.find(({ section }) => section.id === id));
    const missing = model.from.filter((_, index) => from[index] === undefined);
    if (missing.length > 0) return fail(errors, ...missing.map((id) => `${at}: ${id} is not a section of the page`));
    try {
      const read = parseLinkModel(model.source, `models/${model.id}`);
      const items = from.flatMap((found) => (found ? sectionItems(found.section.nodes) : []));
      const layout = linkLayout(read);
      const failed: string[] = [];
      const lines = read.lines.map((line, index): PageLinkLine => {
        const placed: PlacedLine = layout.lines[index] ?? { left: line.left, right: line.right };
        if (line.label === undefined) return placed;
        const label = itemStartingWith(items, line.label);
        if (label === undefined) failed.push(`${at}: no one item starts with ${line.label}`);
        if (placed.row === undefined) {
          failed.push(`${at}: the line ${line.left} — ${line.right} has a label but runs across rows`);
        }
        return label === undefined ? placed : { ...placed, label };
      });
      if (failed.length > 0) return fail(errors, ...failed);
      const [first] = from;
      return [
        {
          ...layout,
          id: model.id,
          title,
          at: (first?.offset ?? 0) + (first?.section.line ?? 0),
          titles: {
            ...(read.left.title === undefined ? {} : { left: read.left.title }),
            ...(read.right.title === undefined ? {} : { right: read.right.title }),
          },
          lines,
        },
      ];
    } catch (error) {
      return fail(errors, error instanceof Error ? error.message : String(error));
    }
  });
  return { links, errors };
}

/** The texts of the specification the drawings show as written: the labels of their lines. */
export function linkLabels(links: PageLinks[]): string[] {
  return links.flatMap((drawing) => drawing.lines.flatMap((line) => (line.label === undefined ? [] : [line.label])));
}

function fail(errors: string[], ...found: string[]): never[] {
  errors.push(...found);
  return [];
}
