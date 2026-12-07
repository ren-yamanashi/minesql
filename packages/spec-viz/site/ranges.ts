import type { RootContent } from "mdast";
import { sectionItems } from "../extract/coverage-sections.ts";
import { inlineMarkdown } from "../extract/markdown.ts";
import type { ModelDiagram } from "../extract/models.ts";
import { parseRangeModel, type RangeModel, type RangeRow } from "../extract/range-model.ts";

/**
 * A bracket over the range named `over`, from `from` to `to` on the line, with words of the specification on it
 * (Markdown).
 */
export interface PageBracket {
  over: string;
  from: number;
  to: number;
  label: string;
}

/** A row with the brackets over its spans: below the last row, above every other row. */
export interface PageRangeRow extends RangeRow {
  above: PageBracket[];
  below: PageBracket[];
}

/** A model of ranges of models/ as the page draws it. */
export interface PageRanges {
  /** The model's file (`optimizer/conditions.md`). */
  id: string;
  /** Empty when the page shows no title above the drawing. */
  title: string;
  /** Orders the page's diagrams and tables as the documents write them. */
  at: number;
  /** The sections it is drawn from, the first the one it stands under. */
  from: string[];
  axis: string;
  length: number;
  rows: PageRangeRow[];
}

/** A section a model may be drawn from: its id, the nodes of its text, and where its heading is on the page. */
export interface RangeSection {
  id: string;
  nodes: RootContent[];
  at: number;
}

/**
 * The models of ranges among `models`, each with its title of `titles` (keyed by the model's file), placed at the
 * heading of the first section it is drawn from. Lists every mismatch: a model without a title or a title of no such
 * model, a section that is not one of `sections`, a model that cannot be read, and the label of a bracket that is not
 * words of an item or a paragraph of its sections.
 */
export function pageRanges(
  models: ModelDiagram[],
  titles: Record<string, string> | undefined,
  sections: RangeSection[],
  where: string,
): { ranges: PageRanges[]; errors: string[] } {
  const own = models.filter((model) => model.kind === "ranges");
  const errors = Object.keys(titles ?? {})
    .filter((id) => !own.some((model) => model.id === id))
    .map((id) => `${where} ranges: ${id} is not a model of ranges`);
  const ranges = own.flatMap((model) => {
    const at = `${where} ranges ${model.id}`;
    const title = titles?.[model.id];
    const from = model.from.map((id) => sections.find((section) => section.id === id));
    const failed = [
      ...(title === undefined ? [`${where} ranges: no title for ${model.id}`] : []),
      ...model.from
        .filter((_, index) => from[index] === undefined)
        .map((id) => `${at}: ${id} is not a section of the page`),
    ];
    let read: RangeModel | undefined;
    try {
      read = parseRangeModel(model.source, `models/${model.id}`);
    } catch (error) {
      failed.push(error instanceof Error ? error.message : String(error));
    }
    const words = from.flatMap((section) => (section ? sectionWords(section.nodes) : []));
    failed.push(
      ...(read?.brackets ?? [])
        .filter((bracket) => !words.some((found) => found.includes(bracket.label)))
        .map((bracket) => `${at}: the label ${bracket.label} is not words of an item or a paragraph of its sections`),
    );
    errors.push(...failed);
    if (failed.length > 0 || !read || title === undefined) return [];
    return [{ id: model.id, title, at: from[0]?.at ?? 0, from: model.from, ...placed(read) }];
  });
  return { ranges, errors };
}

/** The items and the paragraphs of a section's text, as Markdown. */
function sectionWords(nodes: RootContent[]): string[] {
  const paragraphs = nodes.flatMap((node) => (node.type === "paragraph" ? [inlineMarkdown(node.children)] : []));
  return [...sectionItems(nodes), ...paragraphs];
}

/** The line and the rows of the model, each row with the brackets over its spans. */
function placed(model: RangeModel): Pick<PageRanges, "axis" | "length" | "rows"> {
  const rows = model.rows.map((row): PageRangeRow => ({ ...row, above: [], below: [] }));
  for (const bracket of model.brackets) {
    const index = rows.findIndex((row) => row.spans.some((span) => "from" in span && span.name === bracket.over));
    const row = rows[index];
    const span = row?.spans.find((candidate) => "from" in candidate && candidate.name === bracket.over);
    if (!row || !span || !("from" in span)) continue;
    const side = index === rows.length - 1 && rows.length > 1 ? row.below : row.above;
    side.push({ over: bracket.over, from: span.from, to: span.to, label: bracket.label });
  }
  return { axis: model.axis, length: model.length, rows };
}
