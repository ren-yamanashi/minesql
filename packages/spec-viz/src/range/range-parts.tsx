import type { RangeSpan } from "../../extract/range-model.ts";
import type { PageBracket, PageRangeRow } from "../../site/ranges.ts";
import { InlineText } from "../relation/spec-markdown.tsx";
import { glued, labelPlace, pointPlace, stretch } from "./range-layout.ts";

/** A row of the drawing: the brackets above it, its name beside (on a narrow screen, above) its spans, the brackets below. */
export function RangeRow({ row, length }: { row: PageRangeRow; length: number }) {
  return (
    <>
      {row.apart && <div className="range-apart" />}
      {row.above.map((bracket, index) => (
        <Bracket key={`above ${index}`} bracket={bracket} length={length} side="above" />
      ))}
      <div className="range-name" lang="ja">
        <InlineText text={glued(row.name)} />
      </div>
      <div className="range-track">
        {row.spans.map((span, index) => (
          <Span key={index} span={span} length={length} />
        ))}
      </div>
      {row.below.map((bracket, index) => (
        <Bracket key={`below ${index}`} bracket={bracket} length={length} side="below" />
      ))}
    </>
  );
}

/** A range as a box with its name and text, or as a bar when it has neither; a point as a dot on a short line. */
function Span({ span, length }: { span: RangeSpan; length: number }) {
  if ("at" in span) return <span className="range-point" style={pointPlace(span.at, length)} />;
  if (span.name === undefined && span.text === undefined) {
    return <span className="range-bar" style={stretch(span.from, span.to)} />;
  }
  return (
    <span className="range-box" style={stretch(span.from, span.to)} lang="ja">
      {span.name !== undefined && (
        <span className="range-box-name">
          <InlineText text={span.name} />
        </span>
      )}
      {span.text !== undefined && (
        <span className="range-box-text">
          <InlineText text={glued(span.text)} />
        </span>
      )}
    </span>
  );
}

/** A bracket over a range with its ends turned to the row, and its label on the far side of it from the row. */
function Bracket({ bracket, length, side }: { bracket: PageBracket; length: number; side: "above" | "below" }) {
  return (
    <div className={`range-lane range-lane-${side}`}>
      <span className="range-label" style={labelPlace(bracket, length)} lang="ja">
        <InlineText text={glued(bracket.label)} />
      </span>
      <span className="range-bracket" style={stretch(bracket.from, bracket.to)} />
    </div>
  );
}

/** The line the rows lie along: an arrow to the right, with what it holds under its head. */
export function RangeAxis({ axis }: { axis: string }) {
  return (
    <div className="range-axis" lang="ja">
      <InlineText text={axis} />
    </div>
  );
}
