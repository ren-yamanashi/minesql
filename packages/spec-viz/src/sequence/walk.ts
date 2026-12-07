import type { PageBlock, PageNode, PageStep } from "../../site/sequences.ts";

/** A block a step is in, by the keyword and the label the diagram gives it (`loop 接続が閉じるまで`). */
export interface Frame {
  block: string;
  label: string;
}

/** A message or a note the walk reaches, with the blocks it is in, outermost first. */
export interface Visit {
  step: PageStep;
  frames: Frame[];
}

/** A branch the walk can take at a block; `skip` passes the block by. */
export interface Choice {
  label: string;
  skip?: true;
}

/** A block the walk waits at until a branch is chosen. */
export interface Ask {
  block: string;
  choices: Choice[];
}

export interface Unfolded {
  visits: Visit[];
  /** For each choice the walk used, the number of visits before it. */
  asked: number[];
  /** The block the walk waits at after its last visit; undefined at the end of the diagram. */
  ask?: Ask;
}

/** Blocks of which the walk takes one branch: the reader chooses it. */
const chosen = new Set(["alt", "critical"]);
/** Blocks the walk enters or passes by: the reader chooses which. */
const optional = new Set(["opt", "break"]);

/**
 * The visits of a walk through the diagram, as far as `choices` (the branch chosen at each block that asks for one, in
 * order) lead. Other blocks (`loop`, `par`, `rect`) are walked through once, branch after branch.
 */
export function unfold(nodes: PageNode[], choices: number[]): Unfolded {
  const visits: Visit[] = [];
  const asked: number[] = [];
  let ask: Ask | undefined;
  const walk = (children: PageNode[], frames: Frame[]): boolean => {
    for (const node of children) {
      if (node.kind !== "block") {
        visits.push({ step: node, frames });
        continue;
      }
      const branches = branchesTaken(node, choices[asked.length]);
      if (branches === undefined) {
        ask = { block: node.block, choices: choicesOf(node) };
        return false;
      }
      if (chosen.has(node.block) || optional.has(node.block)) asked.push(visits.length);
      for (const branch of branches) {
        const inner = node.block === "rect" ? frames : [...frames, { block: node.block, label: branch.label }];
        if (!walk(branch.nodes, inner)) return false;
      }
    }
    return true;
  };
  walk(nodes, []);
  return { visits, asked, ...(ask ? { ask } : {}) };
}

/** The branches the walk takes through the block; undefined when the block waits on a choice not made yet. */
function branchesTaken(block: PageBlock, choice: number | undefined): PageBlock["branches"] | undefined {
  if (!chosen.has(block.block) && !optional.has(block.block)) return block.branches;
  if (choice === undefined) return undefined;
  if (optional.has(block.block)) return choice === 0 ? block.branches.slice(0, 1) : [];
  const branch = block.branches[choice];
  return branch ? [branch] : [];
}

function choicesOf(block: PageBlock): Choice[] {
  const branches = block.branches.map((branch) => ({ label: branch.label }));
  return optional.has(block.block) ? [...branches.slice(0, 1), { label: "", skip: true }] : branches;
}

/** Where a walk stands: the choices made, and how many of its visits are shown. */
export interface Position {
  choices: number[];
  at: number;
}

/** One visit forward, choosing `choice` first when the walk waits at a block. */
export function stepForward(nodes: PageNode[], position: Position, choice?: number): Position {
  const choices = choice === undefined ? position.choices : [...position.choices, choice];
  const { visits } = unfold(nodes, choices);
  return { choices, at: Math.min(position.at + 1, visits.length) };
}

/** One visit back, forgetting the choices made after the visit it goes back to. */
export function stepBack(nodes: PageNode[], position: Position): Position {
  const at = Math.max(position.at - 1, 0);
  const { asked } = unfold(nodes, position.choices);
  return { choices: position.choices.filter((_, index) => (asked[index] ?? at) < at), at };
}

/**
 * The state of each participant after the visits: the last state a message put its sender in, or the last badge a
 * message put on it.
 */
export function statesAfter(visits: Visit[]): Map<string, string> {
  const states = new Map<string, string>();
  for (const { step } of visits) {
    if (step.kind !== "message") continue;
    if (step.state !== undefined) states.set(step.from, step.state);
    for (const { participant, badge } of step.badges ?? []) states.set(participant, badge);
  }
  return states;
}

/**
 * The position at the first visit whose step passes `test`: on the walk of the choices made, else choosing the first
 * branch at each block the walk waits at after them. The position as it is when no walk reaches such a visit.
 */
export function seekTo(nodes: PageNode[], position: Position, test: (step: PageStep) => boolean): Position {
  let choices = position.choices;
  for (;;) {
    const { visits, asked, ask } = unfold(nodes, choices);
    const index = visits.findIndex((visit) => test(visit.step));
    if (index !== -1) return { choices: choices.filter((_, at) => (asked[at] ?? index) <= index), at: index + 1 };
    if (!ask) return position;
    choices = [...choices, 0];
  }
}
