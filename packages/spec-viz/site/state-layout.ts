import type { StateTexts } from "../c4/texts.ts";
import type { StateTransition } from "../extract/state-diagram.ts";
import type { ProcessStateDiagram } from "../extract/states.ts";

/** A state of the main path, with the transition into it and the transitions that leave it sideways. */
export interface StateRow {
  state: string;
  /** From the start into the first state, or from the state before. */
  into: StateTransition;
  /** The transitions from the state to itself, in the diagram's order. */
  loops?: StateTransition[];
  /** The transition from the state into the sink. */
  toSink?: StateTransition;
  /** The transition from the state back to a state before it on the path: only in a diagram without a sink. */
  back?: StateTransition;
}

/** Where each state and transition of the diagram is drawn (see StateTexts). */
export interface StateLayout {
  rows: StateRow[];
  /** The state every state of the path leads to; none in a diagram whose states lead back along the path. */
  sink?: string;
  /** The states after the sink, one after another, each with the transition into it. */
  tail: { state: string; into: StateTransition }[];
  /** The transition from the last state of the tail (or the sink) into the end. */
  finish?: StateTransition;
  /**
   * The note on the sink, its lines joined (the specification breaks Japanese lines), and the first row it holds for.
   */
  note?: { text: string; from: number };
}

/**
 * Lays the diagram out as `texts` says: the path as rows, the sink beside them, the states after the sink below it.
 * Without a sink, a state of the path may lead back to a state before it instead (one way back from each state).
 * Returns the reasons it cannot when the states and transitions do not fit that shape, so that none is left undrawn.
 */
export function stateLayout(
  diagram: ProcessStateDiagram["diagram"],
  texts: Pick<StateTexts, "path" | "sink" | "noteFrom">,
): StateLayout | { errors: string[] } {
  const { path, sink, noteFrom } = texts;
  const errors: string[] = [];
  const leaving = (state: string) => diagram.transitions.filter((transition) => transition.from === state);
  const tail: StateLayout["tail"] = [];
  let finish: StateTransition | undefined;
  const taken = new Set<string>();
  for (let at = sink; at !== undefined;) {
    const next = leaving(at);
    const [only] = next;
    if (next.length !== 1 || !only) {
      if (next.length > 1) errors.push(`${at} has more than one transition after ${sink}`);
      break;
    }
    taken.add(only.id);
    if (only.to === diagram.end) {
      finish = only;
      break;
    }
    if (tail.some((entry) => entry.state === only.to) || only.to === sink) {
      errors.push(`the states after ${sink} go round`);
      break;
    }
    tail.push({ state: only.to, into: only });
    at = only.to;
  }
  const placed = [...path, ...(sink === undefined ? [] : [sink]), ...tail.map((entry) => entry.state)];
  errors.push(
    ...diagram.states.filter((state) => !placed.includes(state)).map((state) => `${state} is not placed`),
    ...placed
      .filter((state) => !diagram.states.includes(state))
      .map((state) => `${state} is not a state of the diagram`),
    ...placed.filter((state, index) => placed.indexOf(state) !== index).map((state) => `${state} is placed twice`),
  );
  const rows = path.flatMap((state, index): StateRow[] => {
    const before = index === 0 ? diagram.start : path[index - 1];
    const into = diagram.transitions.find((transition) => transition.from === before && transition.to === state);
    if (!into) {
      errors.push(`no transition from ${before} to ${state}`);
      return [];
    }
    const loops = leaving(state).filter((transition) => transition.to === state);
    const toSink = leaving(state).find((transition) => transition.to === sink);
    const backward = (transition: StateTransition) => path.slice(0, index).includes(transition.to);
    const back = sink === undefined ? leaving(state).find(backward) : undefined;
    for (const transition of [into, ...loops, toSink, back]) if (transition) taken.add(transition.id);
    return [
      {
        state,
        into,
        ...(loops.length > 0 ? { loops } : {}),
        ...(toSink ? { toSink } : {}),
        ...(back ? { back } : {}),
      },
    ];
  });
  errors.push(
    ...diagram.transitions
      .filter((transition) => !taken.has(transition.id))
      .map((transition) => `the transition from ${transition.from} to ${transition.to} is not placed`),
  );
  const notes = diagram.notes.filter((note) => sink !== undefined && note.state === sink);
  errors.push(
    ...diagram.notes.filter((note) => !notes.includes(note)).map((note) => `the note on ${note.state} is not placed`),
  );
  const from = noteFrom === undefined ? 0 : path.indexOf(noteFrom);
  if (from < 0) errors.push(`noteFrom ${noteFrom ?? ""} is not in the path`);
  if (notes.length > 1) errors.push(`more than one note on ${sink ?? ""}`);
  if (errors.length > 0) return { errors };
  const [note] = notes;
  return {
    rows,
    ...(sink === undefined ? {} : { sink }),
    tail,
    ...(finish ? { finish } : {}),
    ...(note ? { note: { text: note.text.replaceAll("\n", ""), from } } : {}),
  };
}
