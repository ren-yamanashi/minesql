import type { CSSProperties } from "react";
import type { RangeSpan } from "../../extract/range-model.ts";
import type { PageBracket, PageRanges } from "../../site/ranges.ts";
import { fill, type UiTexts } from "../../site/ui-texts.ts";
import type { TextGroup } from "../ui/diagram-text.ts";

/**
 * The columns of the line from `from` to `to`: the line is a grid with a column for each whole number of its length, so
 * that every row and bracket of a drawing puts a place at the same spot.
 */
export function stretch(from: number, to: number): CSSProperties {
  return { gridColumn: `${from + 1} / ${to + 1}` };
}

/** A point's place along the line, as a share of the line (`--range-at`). */
export function pointPlace(at: number, length: number): CSSProperties {
  return { "--range-at": `${(at / length) * 100}%` } as CSSProperties;
}

/**
 * Where a bracket's label stands: from the bracket's start to the end of the line when the bracket's middle is in the
 * first half of the line, else from the start of the line to the bracket's end, so that a label longer than its
 * bracket has the wider side of the line to run on.
 */
export function labelPlace(bracket: PageBracket, length: number): CSSProperties {
  return bracket.from + bracket.to <= length
    ? { gridColumn: `${bracket.from + 1} / ${length + 1}`, textAlign: "start" }
    : { gridColumn: `1 / ${bracket.to + 1}`, textAlign: "end" };
}

/**
 * The text with the spaces before and after a number made ones a line does not break at: the specification spaces a
 * number off from the word it counts (`1 個`, `フレーム 1`), and a break there splits the two.
 */
export function glued(text: string): string {
  return text.replace(/(?<=\S) (?=\d)|(?<=\d) (?=\S)/g, " ");
}

const plain = (markdown: string) => markdown.replaceAll("`", "");

/** The drawing as text: the line, each row from the top with its spans, and the brackets with their labels. */
export function rangeText(ranges: PageRanges, words: UiTexts["ranges"]): TextGroup[] {
  const spanText = (span: RangeSpan): string => {
    if ("at" in span) return fill(words.point, { at: String(span.at) });
    const ends = { from: String(span.from), to: String(span.to) };
    const named = [span.name, span.text].filter((part) => part !== undefined).map(plain);
    return named.length > 0 ? fill(words.box, { ...ends, name: named.join(", ") }) : fill(words.bar, ends);
  };
  const brackets = ranges.rows.flatMap((row) => [...row.above, ...row.below]);
  return [
    {
      heading: fill(words.rows, { axis: plain(ranges.axis), length: String(ranges.length) }),
      items: ranges.rows.map((row) => ({
        key: row.name,
        text: plain(row.name),
        children: row.spans.map((span, index) => ({ key: String(index), text: spanText(span), children: [] })),
      })),
    },
    {
      heading: words.brackets,
      items: brackets.map((bracket, index) => ({
        key: `${bracket.over} ${index}`,
        text: fill(words.bracket, { name: plain(bracket.over), label: plain(bracket.label) }),
        children: [],
      })),
    },
  ];
}
