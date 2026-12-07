import type { CSSProperties } from "react";
import texts from "virtual:ui-texts";
import type { PageRanges } from "../../site/ranges.ts";
import { DecorDrawing } from "../ui/decor.tsx";
import { Figure } from "../ui/figure.tsx";
import { Section } from "../ui/section.tsx";
import { TextAlternative } from "../ui/text-alternative.tsx";
import { useViewport } from "../viewport/viewport.ts";
import { rangeText } from "./range-layout.ts";
import { RangeAxis, RangeRow } from "./range-parts.tsx";

const words = texts.ranges;

/**
 * Rows of ranges and points along one line, each row under its name, with brackets over ranges carrying words of the
 * specification. Screen readers read the text in place of the drawing; on a narrow screen each name stands above its row.
 */
export function RangeMap({ ranges }: { ranges: PageRanges }) {
  const narrow = useViewport() === "narrow";
  const style = { "--range-length": ranges.length } as CSSProperties;
  const body = (
    <Figure name={ranges.title || words.diagram}>
      <TextAlternative groups={rangeText(ranges, words)} />
      <DecorDrawing>
        <div className={narrow ? "range-map range-map-narrow" : "range-map"} style={style}>
          {ranges.rows.map((row) => (
            <RangeRow key={row.name} row={row} length={ranges.length} />
          ))}
          <RangeAxis axis={ranges.axis} />
        </div>
      </DecorDrawing>
    </Figure>
  );
  return ranges.title ? (
    <Section className="flow ranges" heading={ranges.title} headingClassName="flow-title">
      {body}
    </Section>
  ) : (
    <div className="flow ranges">{body}</div>
  );
}
