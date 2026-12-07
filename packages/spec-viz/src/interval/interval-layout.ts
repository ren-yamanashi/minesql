import type { CSSProperties } from "react";
import type { PageInterval, StageSpan } from "../../site/intervals.ts";
import { fill, type UiTexts } from "../../site/ui-texts.ts";
import type { TextGroup } from "../ui/diagram-text.ts";

/** Where a part sits in the drawing's grid. */
export type Place = Pick<CSSProperties, "gridRow" | "gridColumn">;

/** The grid of an interval diagram, and where each of its parts sits in it. */
export interface IntervalPlaces {
  columns: string;
  rows: string;
  stage: (index: number) => Place;
  /** The arrow from the stage to the next one. */
  arrow: (index: number) => Place;
  span: (limit: number, span: StageSpan) => Place;
  repeat: (repeat: { from: number; to: number }) => Place & { "--stages": number };
  /** The characters of the longest name of a limit: a narrow screen makes a stage tall enough for it, written down. */
  longestName: number;
  /** The indexes of the limits in the order they sit, which the keyboard follows. */
  order: number[];
}

/**
 * Where the parts sit: on a wide screen, a row for each limit, and the stages side by side with an arrow column
 * between two of them below the rows, then the repeat; on a narrow screen the same turned, the stages down the second
 * column, the repeat in the first, and a column for each limit, those guarding only at stages next to the stages. A
 * span covers its stages and the arrows between them, and carries the limit's name.
 */
export function place(interval: PageInterval, narrow: boolean): IntervalPlaces {
  const count = interval.stages.length;
  const limits = interval.limits.length;
  const longestName = Math.max(0, ...interval.limits.map((limit) => [...limit.name].length));
  const stages = Array.from({ length: count }, (_, index) =>
    index === 0 ? "var(--interval-stage)" : "var(--interval-arrow) var(--interval-stage)",
  ).join(" ");
  // The line of the stage, and of the stage after the last a span covers.
  const start = (stage: number) => 1 + 2 * stage;
  const end = (stage: number) => 2 + 2 * stage;
  const covered = (span: StageSpan) => ("at" in span ? `${start(span.at)}` : `${start(span.from)} / ${end(span.to)}`);
  const repeat = ({ from, to }: { from: number; to: number }) => `${start(from)} / ${end(to)}`;
  const listed = interval.limits.map((_, index) => index);
  if (narrow) {
    // A point stands a column away from its stage for each limit before it: one beside the stage reads as on it.
    const pointsOnly = (index: number) => interval.limits[index]?.spans.every((span) => "at" in span) ?? false;
    const order = [...listed.filter(pointsOnly), ...listed.filter((index) => !pointsOnly(index))];
    return {
      columns: `var(--interval-repeat) var(--interval-stage-width) repeat(${limits}, var(--interval-limit))`,
      rows: stages,
      stage: (index) => ({ gridRow: start(index), gridColumn: 2 }),
      arrow: (index) => ({ gridRow: start(index) + 1, gridColumn: 2 }),
      span: (limit, span) => ({ gridRow: covered(span), gridColumn: 3 + order.indexOf(limit) }),
      repeat: (span) => ({ gridRow: repeat(span), gridColumn: 1, "--stages": span.to - span.from + 1 }),
      longestName,
      order,
    };
  }
  return {
    columns: stages,
    rows: `repeat(${limits}, var(--interval-limit)) max-content var(--interval-repeat)`,
    stage: (index) => ({ gridRow: limits + 1, gridColumn: start(index) }),
    arrow: (index) => ({ gridRow: limits + 1, gridColumn: start(index) + 1 }),
    span: (limit, span) => ({ gridRow: limit + 1, gridColumn: covered(span) }),
    longestName,
    repeat: (span) => ({ gridRow: limits + 2, gridColumn: repeat(span), "--stages": span.to - span.from + 1 }),
    order: listed,
  };
}

/** The diagram as text: the stages in order, which of them repeat, and each limit with the stages it guards. */
export function intervalText(interval: PageInterval, words: UiTexts["intervals"]): TextGroup[] {
  const stage = (index: number) => interval.stages[index] ?? "";
  const spanText = (span: StageSpan) =>
    "at" in span
      ? fill(words.point, { stage: stage(span.at) })
      : span.from === span.to
        ? stage(span.from)
        : fill(words.span, { from: stage(span.from), to: stage(span.to) });
  const { repeat } = interval;
  return [
    {
      heading: words.stages,
      items: [
        ...interval.stages.map((name) => ({ key: name, text: name, children: [] })),
        ...(repeat
          ? [
              {
                key: "repeat",
                text: fill(words.repeat, { from: stage(repeat.from), to: stage(repeat.to) }),
                children: [],
              },
            ]
          : []),
      ],
    },
    {
      heading: words.limits,
      items: interval.limits.map((limit) => ({
        key: limit.name,
        text: fill(words.limit, {
          name: limit.name,
          spans: limit.spans.map(spanText).join(", "),
          description: limit.description.replaceAll("`", ""),
        }),
        children: [],
      })),
    },
  ];
}
