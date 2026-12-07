import type { IntervalSpan, IntervalTexts } from "../c4/texts-yaml-drawings.ts";
import type { CoverageSection } from "../extract/coverage-sections.ts";
import { itemText, topLevelItems } from "../extract/markdown.ts";

/** A span of the stages by their indexes: from a stage to a stage (both included), or a point at a stage. */
export type StageSpan = { from: number; to: number } | { at: number };

/** An item of the section's list (`名前: 説明`) with the spans of the stages it guards. */
export interface IntervalLimit {
  name: string;
  /** Markdown. */
  description: string;
  spans: StageSpan[];
}

/** The stages of something's life side by side, and over them the spans each item of a section's list guards. */
export interface PageInterval {
  id: string;
  title: string;
  /** Orders the page's diagrams and tables as the documents write them. */
  at: number;
  stages: string[];
  /** The indexes of the first and the last of the stages that repeat. */
  repeat?: { from: number; to: number };
  /** In the order the section lists them. */
  limits: IntervalLimit[];
}

/**
 * The interval diagram of the section, `offset` lines after the start of its document. Lists why it cannot be drawn: an
 * item of the section's list not of the form `名前: 説明` or with more under it (a nested list), an item without spans or spans of no item, and a stage that
 * is not one of `stages` (or a span that ends before it starts).
 */
export function pageInterval(
  section: CoverageSection,
  texts: IntervalTexts,
  offset: number,
): { interval: PageInterval } | { errors: string[] } {
  const listed = section.nodes.flatMap((node) => (node.type === "list" ? node.children : []));
  const items = topLevelItems(section.nodes);
  const stage = (name: string) => texts.stages.indexOf(name);
  const named = (names: string[]) => names.filter((name) => stage(name) === -1).map((name) => `${name} is not a stage`);
  const spanned = Object.keys(texts.spans);
  const errors = [
    ...(listed.length === items.length ? [] : ["an item of the list is not of the form 名前: 説明"]),
    ...listed
      .filter((item) => item.children.length > 1)
      .map((item) => `the item ${itemText(item)} has more under it than 名前: 説明`),
    ...items.filter((item) => !spanned.includes(item.name)).map((item) => `no spans for ${item.name}`),
    ...spanned.filter((name) => !items.some((item) => item.name === name)).map((name) => `${name} is not an item`),
    ...named(Object.values(texts.spans).flatMap((spans) => spans.flatMap(stagesOf))),
    ...named(texts.repeat ? [texts.repeat.from, texts.repeat.to] : []),
    ...Object.entries(texts.spans).flatMap(([name, spans]) =>
      spans.some((span) => "from" in span && span.to !== undefined && stage(span.to) < stage(span.from))
        ? [`a span of ${name} ends before it starts`]
        : [],
    ),
  ];
  if (errors.length > 0) return { errors };
  const index = (span: IntervalSpan): StageSpan =>
    "at" in span ? { at: stage(span.at) } : { from: stage(span.from), to: stage(span.to ?? span.from) };
  return {
    interval: {
      id: section.id,
      title: texts.title,
      at: offset + section.line,
      stages: texts.stages,
      ...(texts.repeat ? { repeat: { from: stage(texts.repeat.from), to: stage(texts.repeat.to) } } : {}),
      limits: items.map((item) => ({
        name: item.name,
        description: item.description,
        spans: (texts.spans[item.name] ?? []).map(index),
      })),
    },
  };
}

function stagesOf(span: IntervalSpan): string[] {
  return "at" in span ? [span.at] : [span.from, ...(span.to === undefined ? [] : [span.to])];
}
