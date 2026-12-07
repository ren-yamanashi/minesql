import type { CSSProperties } from "react";
import texts from "virtual:ui-texts";
import type { PageInterval } from "../../site/intervals.ts";
import { Figure } from "../ui/figure.tsx";
import { Section } from "../ui/section.tsx";
import { TextAlternative } from "../ui/text-alternative.tsx";
import { useViewport } from "../viewport/viewport.ts";
import { intervalText, place } from "./interval-layout.ts";
import { LimitSpan, Repeat, Stage, StageArrow } from "./interval-parts.tsx";

const words = texts.intervals;

/**
 * The stages of something's life side by side, and the spans of them each item of the section's list guards: a row of
 * brackets over the stages for each item, each with the item's name, whose description shows on hover and focus. On a
 * narrow screen the stages run down and the brackets stand beside them.
 */
export function IntervalMap({ interval }: { interval: PageInterval }) {
  const narrow = useViewport() === "narrow";
  const at = place(interval, narrow);
  const title = interval.title || words.diagram;
  const style = {
    gridTemplateColumns: at.columns,
    gridTemplateRows: at.rows,
    "--interval-name": at.longestName,
  } as CSSProperties;
  const body = (
    <Figure name={title}>
      <TextAlternative groups={intervalText(interval, words)} />
      <div className={narrow ? "interval-map interval-map-narrow" : "interval-map"} style={style}>
        {interval.stages.map((stage, index) => [
          <Stage key={`stage ${stage}`} name={stage} place={at.stage(index)} />,
          index < interval.stages.length - 1 && (
            <StageArrow key={`arrow ${stage}`} place={at.arrow(index)} narrow={narrow} />
          ),
        ])}
        {interval.repeat && <Repeat place={at.repeat(interval.repeat)} narrow={narrow} />}
        {at.order.flatMap((row) => {
          const limit = interval.limits[row];
          if (!limit) return [];
          const hint = { id: `${interval.id}#${limit.name}`, title: limit.name, description: limit.description };
          return limit.spans.map((span, index) => (
            <LimitSpan
              key={`span ${limit.name} ${index}`}
              hint={hint}
              span={span}
              place={at.span(row, span)}
              focusable={index === 0}
            />
          ));
        })}
      </div>
    </Figure>
  );
  return interval.title ? (
    <Section className="flow interval" heading={interval.title} headingClassName="flow-title">
      <p className="interval-hint">{words.hint}</p>
      {body}
    </Section>
  ) : (
    <div className="flow interval">
      <p className="interval-hint">{words.hint}</p>
      {body}
    </div>
  );
}
