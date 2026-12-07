import type { StateTransition } from "../../extract/state-diagram.ts";

interface Diagram {
  start: string;
  end?: string;
  transitions: StateTransition[];
}

/** Where a walk of a state diagram stands after the transitions the reader has chosen. */
export interface StateWalk {
  /** The current state: the start before the first transition. */
  current: string;
  /** The transition taken last; undefined before the first. */
  last?: StateTransition;
  /** The states and the transitions passed, the current ones included. */
  states: Set<string>;
  transitions: Set<string>;
  /** The transitions the reader can choose from the current state. */
  options: StateTransition[];
  /** No transition is left to choose: the transitions without a label into the end are passed with it. */
  ended: boolean;
}

/**
 * The walk after the transitions of `path` (their ids), taken one after another from the start. A transition without a
 * label into the end is not a choice: the walk ends at the state it leaves.
 */
export function walkStates(diagram: Diagram, path: string[]): StateWalk {
  const states = new Set([diagram.start]);
  const transitions = new Set<string>();
  let current = diagram.start;
  let last: StateTransition | undefined;
  for (const id of path) {
    const taken = diagram.transitions.find((transition) => transition.id === id && transition.from === current);
    if (!taken) throw new Error(`no transition ${id} from ${current}`);
    transitions.add(taken.id);
    states.add(taken.to);
    current = taken.to;
    last = taken;
  }
  const leaving = diagram.transitions.filter((transition) => transition.from === current);
  const options = leaving.filter((transition) => transition.to !== diagram.end || transition.label !== "");
  const ended = options.length === 0;
  if (ended) {
    for (const transition of leaving) {
      transitions.add(transition.id);
      states.add(transition.to);
    }
  }
  return { current, ...(last ? { last } : {}), states, transitions, options, ended };
}
