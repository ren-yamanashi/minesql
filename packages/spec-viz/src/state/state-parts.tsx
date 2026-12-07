import type { CSSProperties, Ref } from "react";
import type { StateTransition } from "../../extract/state-diagram.ts";
import type { PageState } from "../../site/states.ts";
import { Button } from "../ui/button.tsx";
import { Decor } from "../ui/decor.tsx";
import { hintTrigger, type Hint } from "../ui/hint.ts";

/** How far the walk has come to a state or a transition. */
export type Reach = "current" | "option" | "visited" | "idle";

/** Where a part sits in the drawing's grid. */
export type Place = Pick<CSSProperties, "gridRow" | "gridColumn">;

interface BoxProps {
  state: PageState;
  reach: Reach;
  place: Place;
  hint: Hint | undefined;
  className?: string;
  ref?: Ref<HTMLDivElement>;
}

/** A state: the name the specification gives it, large, and its id, small; its meaning shows on hover and focus. */
export function StateBox({ state, reach, place, hint, className, ref }: BoxProps) {
  const trigger = hint && hintTrigger(hint);
  return (
    <div
      ref={ref}
      className={["state-box", `state-${reach}`, className].filter(Boolean).join(" ")}
      style={place}
      {...trigger?.props}
    >
      {state.name && (
        // The browser breaks a Japanese name between phrases only when it knows the language.
        <span className="state-name" lang="ja">
          {state.name}
        </span>
      )}
      <code className="state-id">{withBreaks(state.id)}</code>
    </div>
  );
}

/** An id that may break after each underscore (`accepted_with_session`), not inside its words. */
function withBreaks(id: string) {
  return id.split(/(?<=_)/).map((part, index) => (
    <span key={index}>
      {part}
      <wbr />
    </span>
  ));
}

interface LabelProps {
  transition: StateTransition;
  reach: Reach;
  /** What a screen reader calls the label while it can be chosen. */
  name: string;
  onChoose: (transition: StateTransition) => void;
}

/**
 * The label of a transition, a button while it can be chosen. It breaks only after a `/` between its events, so that
 * the words stay whole, except where the drawing breaks an event between its phrases (src/styles/state-parts.css).
 */
export function TransitionLabel({ transition, reach, name, onChoose }: LabelProps) {
  const parts = transition.label.split(" / ");
  const text = parts.flatMap((part, index) => [
    ...(index > 0 ? [" "] : []),
    // The browser breaks a Japanese label between phrases only when it knows the language.
    <span className="state-label-part" lang="ja" key={index}>
      {index < parts.length - 1 ? `${part} /` : part}
    </span>,
  ]);
  if (reach !== "option") return <span className={`state-label state-${reach}`}>{text}</span>;
  return (
    <Button kind="plain" className="state-label state-option" name={name} onClick={() => onChoose(transition)}>
      {text}
    </Button>
  );
}

interface ArrowProps {
  direction: "down" | "right";
  reach: Reach;
  place: Place;
  label?: React.ReactNode;
  className?: string;
}

/** A straight arrow of a transition with its label: beside a downward arrow, above an arrow to the right. */
export function Arrow({ direction, reach, place, label, className }: ArrowProps) {
  return (
    <div
      className={["state-arrow", `state-arrow-${direction}`, `state-${reach}`, className].filter(Boolean).join(" ")}
      style={place}
    >
      <Decor className="state-line" />
      {label}
    </div>
  );
}

/** The start or the end of the diagram (`[*]`). */
export function Terminal({ kind, reach, place }: { kind: "start" | "end"; reach: Reach; place: Place }) {
  return (
    <div className={`state-terminal state-terminal-${kind} state-${reach}`} style={place}>
      <Decor className="state-dot" />
    </div>
  );
}

interface BackProps {
  reach: Reach;
  /** The rows of the state the transition leaves and of the state before it on the path that it goes back to. */
  from: number;
  to: number;
  label?: React.ReactNode;
}

/**
 * A transition back along the path: out of the right of the state it leaves, up beside the path with its label, and
 * into the right of the state it goes back to.
 */
export function BackArrow({ reach, from, to, label }: BackProps) {
  const tone = `state-arrow state-${reach}`;
  return (
    <>
      <Decor className={`${tone} state-back state-back-out`} style={{ gridRow: from, gridColumn: "arrow / note" }} />
      <div className={`${tone} state-back-up`} style={{ gridRow: `${to + 1} / ${from}`, gridColumn: "band / span 2" }}>
        <Decor className="state-line" />
        {label}
      </div>
      <Decor className={`${tone} state-back state-back-in`} style={{ gridRow: to, gridColumn: "arrow / note" }} />
    </>
  );
}
