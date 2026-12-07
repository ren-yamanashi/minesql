import type { ReactNode, Ref } from "react";
import texts from "virtual:ui-texts";
import type { StateTransition } from "../../extract/state-diagram.ts";
import type { PageState, PageStateDiagram } from "../../site/states.ts";
import { fill } from "../../site/ui-texts.ts";
import { Decor } from "../ui/decor.tsx";
import { Arrow, BackArrow, type Place, type Reach, StateBox, Terminal, TransitionLabel } from "./state-parts.tsx";
import { stateHint } from "./state-text.ts";
import type { StateWalk } from "./walk.ts";

const words = texts.states;

interface StateMapProps {
  diagram: PageStateDiagram;
  walk: StateWalk;
  named: (state: string) => string;
  /** The narrow screen: the transition into itself takes a row of its own under its state. */
  narrow: boolean;
  onChoose: (transition: StateTransition) => void;
  /** The drawing, whose buttons are the transitions that can be chosen. */
  ref?: Ref<HTMLDivElement>;
  /** The box of the current state. */
  currentRef?: Ref<HTMLDivElement>;
}

// The columns of the grid (src/styles/states.css).
const columns = { loop: "loop", path: "path", arrow: "arrow", band: "band", note: "note" } as const;
const at = (row: number, column: keyof typeof columns, rows = 1): Place => ({
  gridRow: `${row} / span ${rows}`,
  gridColumn: columns[column],
});

/**
 * The state diagram laid out as its texts say: the main path down the left, a transition from each of its states to
 * the sink beside them, the sink as a band across their rows with the states after it below, and the note beside the
 * band over the rows it holds for. Each part shows how far the walk has come to it.
 */
export function StateMap({ diagram, walk, named, narrow, onChoose, ref, currentRef }: StateMapProps) {
  const options = new Set(walk.options.map((option) => option.id));
  const reachOf = (transition: StateTransition): Reach => {
    // A transition into the state it leaves can be chosen again right after it is chosen.
    if (options.has(transition.id)) return "option";
    if (walk.last?.id === transition.id) return "current";
    return walk.transitions.has(transition.id) ? "visited" : "idle";
  };
  const stateReach = (state: string): Reach => {
    if (walk.current === state) return "current";
    return walk.states.has(state) ? "visited" : "idle";
  };
  const label = (transition: StateTransition) =>
    transition.label ? (
      <TransitionLabel
        transition={transition}
        reach={reachOf(transition)}
        name={fill(words.choose, { label: transition.label, to: named(transition.to) })}
        onChoose={onChoose}
      />
    ) : undefined;
  const box = (state: PageState | undefined, place: Place, className?: string) =>
    state && (
      <StateBox
        key={state.id}
        state={state}
        reach={stateReach(state.id)}
        place={place}
        hint={stateHint(diagram.id, state, named(state.id))}
        {...(className ? { className } : {})}
        {...(walk.current === state.id && currentRef ? { ref: currentRef } : {})}
      />
    );
  const stateOf = (id: string) => diagram.states.find((state) => state.id === id);

  const parts: ReactNode[] = [
    <Terminal key="start" kind="start" reach={stateReach(diagram.start)} place={at(1, "path")} />,
  ];
  let row = 2;
  const rowsAt: number[] = [];
  // The keyboard's order: from a state, the way on along the path (or the loops) before the way out to the sink.
  let leaving: ReactNode[] = [];
  for (const { state, into, loops = [], toSink, back } of diagram.rows) {
    parts.push(
      <Arrow
        key={into.id}
        direction="down"
        reach={reachOf(into)}
        place={{ gridRow: row, gridColumn: "path / band" }}
        label={label(into)}
      />,
      ...leaving,
    );
    leaving = [];
    rowsAt.push(row + 1);
    parts.push(box(stateOf(state), at(row + 1, "path")));
    const sinkward = toSink && (
      <Arrow
        key={toSink.id}
        direction="right"
        reach={reachOf(toSink)}
        place={at(row + 1, "arrow")}
        label={label(toSink)}
      />
    );
    row += 2;
    const loopOf = (loop: StateTransition, place?: Place) => (
      <div key={loop.id} className={`state-loop state-${reachOf(loop)}`} style={place}>
        {label(loop)}
        <Decor className="state-loop-mark">↻</Decor>
      </div>
    );
    if (narrow) {
      for (const loop of loops) {
        leaving.push(loopOf(loop, { gridRow: row, gridColumn: "path / band" }));
        row += 1;
      }
    } else if (loops.length > 1) {
      leaving.push(
        <div key={`${state} loops`} className="state-loops" style={at(row - 1, "loop")}>
          {loops.map((loop) => loopOf(loop))}
        </div>,
      );
    } else if (loops[0]) leaving.push(loopOf(loops[0], at(row - 1, "loop")));
    if (sinkward) leaving.push(sinkward);
    const from = rowsAt.at(-1);
    const to = rowsAt[diagram.rows.findIndex((candidate) => candidate.state === back?.to)];
    if (back && from !== undefined && to !== undefined) {
      leaving.push(<BackArrow key={back.id} reach={reachOf(back)} from={from} to={to} label={label(back)} />);
    }
  }
  parts.push(...leaving);
  const [first = 2] = rowsAt;
  if (diagram.sink !== undefined) {
    parts.push(box(stateOf(diagram.sink), at(first, "band", row - first), "state-band"));
  }
  if (diagram.note) {
    const from = rowsAt[diagram.note.from] ?? first;
    parts.push(
      // The note is in Japanese: the browser breaks it between phrases only when it knows the language.
      <p key="note" className="state-note" lang="ja" style={at(from, "note", row - from)}>
        {diagram.note.text}
      </p>,
    );
  }
  const below = (at: number): Place =>
    narrow ? { gridRow: at, gridColumn: "band / span 2" } : { gridRow: at, gridColumn: columns.band };
  const tailArrow = (at: number): Place => ({ gridRow: at, gridColumn: narrow ? "arrow / span 3" : "band / span 2" });
  for (const { state, into } of diagram.tail) {
    const place = tailArrow(row);
    parts.push(
      <Arrow
        key={into.id}
        direction="down"
        reach={reachOf(into)}
        place={place}
        label={label(into)}
        className="state-arrow-band"
      />,
    );
    parts.push(box(stateOf(state), below(row + 1)));
    row += 2;
  }
  if (diagram.finish) {
    const finish = diagram.finish;
    const place = tailArrow(row);
    parts.push(
      <Arrow key={finish.id} direction="down" reach={reachOf(finish)} place={place} className="state-arrow-band" />,
    );
    parts.push(<Terminal key="end" kind="end" reach={stateReach(finish.to)} place={below(row + 1)} />);
  }
  return (
    <div
      className={[
        "state-map",
        narrow && "state-map-narrow",
        diagram.sink === undefined && "state-map-sinkless",
        diagram.rows.some((entry) => (entry.loops?.length ?? 0) > 1) && "state-map-stacked",
      ]
        .filter(Boolean)
        .join(" ")}
      ref={ref}
    >
      {parts}
    </div>
  );
}
