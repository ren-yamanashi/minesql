import type { CSSProperties } from "react";
import type { StageSpan } from "../../site/intervals.ts";
import { inlineHtml } from "../layout/field-html.ts";
import { Decor } from "../ui/decor.tsx";
import { type Hint, hintTrigger } from "../ui/hint.ts";
import type { Place } from "./interval-layout.ts";

/** A limit's name and what it guards against (Markdown). */
interface LimitHint {
  id: string;
  title: string;
  description: string;
}

const hintOf = ({ id, title, description }: LimitHint): Hint => ({
  id,
  title,
  html: `<p>${inlineHtml(description)}</p>`,
});

/** A stage of the life, in a box. */
export function Stage({ name, place }: { name: string; place: Place }) {
  return (
    // The browser breaks a Japanese name between phrases only when it knows the language.
    <div className="interval-stage" style={place} lang="ja">
      {name}
    </div>
  );
}

/** The arrow from a stage to the next one: to the right, or down on a narrow screen. */
export function StageArrow({ place, narrow }: { place: Place; narrow: boolean }) {
  return <Decor className={narrow ? "interval-arrow interval-arrow-down" : "interval-arrow"} style={place} />;
}

/** The arrow from the last of the stages that repeat back to the first, below them (beside them on a narrow screen). */
export function Repeat({ place, narrow }: { place: Place & { "--stages": number }; narrow: boolean }) {
  return (
    <Decor
      className={narrow ? "interval-repeat interval-repeat-narrow" : "interval-repeat"}
      style={place as CSSProperties}
    />
  );
}

interface LimitSpanProps {
  hint: LimitHint;
  span: StageSpan;
  place: Place;
  /** Whether the keyboard stops at it: once for each limit, at its first span. */
  focusable: boolean;
}

/**
 * The bracket of a limit over the stages it guards, or a pin at the stage it guards at, with the limit's name on it;
 * shows the limit's description on hover and focus.
 */
export function LimitSpan({ hint, span, place, focusable }: LimitSpanProps) {
  // A span after the first of its limit leaves the focus to the first (`false` adds no stop of the keyboard).
  const trigger = hintTrigger(hintOf(hint), focusable);
  return (
    <div className={"at" in span ? "interval-span interval-point" : "interval-span"} style={place} {...trigger.props}>
      <span className="interval-name" lang="ja">
        {hint.title}
      </span>
      <Decor className="interval-bracket" />
    </div>
  );
}
