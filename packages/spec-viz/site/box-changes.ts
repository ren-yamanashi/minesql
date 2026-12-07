import { boxId, type ScenarioBox } from "../extract/scenario-box.ts";
import type { BoxesState } from "../extract/scenario-boxes.ts";
import { isRun, type ListState } from "../extract/scenario-list.ts";
import type { Scenario, ScenarioSet } from "../extract/scenarios.ts";

/** Where a box a step removed is drawn: beyond the end of the row or the list it was nearer to. */
export type RemovedAt = "start" | "end";

/**
 * What a step did to a row or a list of boxes, by the boxes' ids: the boxes it added, the boxes it took out of their
 * order (or across the divider of a list), the new tags of a box it kept and whether it renamed it, and the boxes it
 * removed.
 */
export interface BoxChanges {
  added: string[];
  moved: string[];
  renamed: string[];
  newTags: Record<string, string[]>;
  removed: { box: ScenarioBox; at: RemovedAt }[];
}

export const noChanges: BoxChanges = { added: [], moved: [], renamed: [], newTags: {}, removed: [] };

/** The changes from the boxes `before` to the boxes `after` (see BoxChanges). */
export function boxChanges(before: ScenarioBox[], after: ScenarioBox[]): BoxChanges {
  const beforeIds = before.map(boxId);
  const afterIds = after.map(boxId);
  const kept = afterIds.filter((id) => beforeIds.includes(id));
  const inOrder = keptInOrder(
    beforeIds.filter((id) => kept.includes(id)),
    kept,
  );
  const newTags: Record<string, string[]> = {};
  for (const box of after) {
    const old = before.find((candidate) => boxId(candidate) === boxId(box));
    const added = (box.tags ?? []).filter((tag) => old && !(old.tags ?? []).includes(tag));
    if (added.length > 0) newTags[boxId(box)] = added;
  }
  return {
    added: afterIds.filter((id) => !beforeIds.includes(id)),
    moved: kept.filter((id) => !inOrder.has(id)),
    renamed: after.flatMap((box) => {
      const old = before.find((candidate) => boxId(candidate) === boxId(box));
      return old && old.name !== box.name ? [boxId(box)] : [];
    }),
    newTags,
    removed: before.flatMap((box, index) =>
      afterIds.includes(boxId(box)) ? [] : [{ box, at: index < before.length / 2 ? "start" : "end" }],
    ),
  };
}

/**
 * The ids that keep their order from `before` to `after` (both the same ids): the most ids found in the same order in
 * both, and where two such choices are as many, the one that keeps the ids earlier in `before`, so that a box taken to
 * the front is the one that moved.
 */
function keptInOrder(before: string[], after: string[]): Set<string> {
  const longest = before.map(() => after.map(() => 0));
  const at = (i: number, j: number) => longest[i]?.[j] ?? 0;
  for (let i = before.length - 1; i >= 0; i--) {
    for (let j = after.length - 1; j >= 0; j--) {
      const row = longest[i];
      if (row) row[j] = before[i] === after[j] ? at(i + 1, j + 1) + 1 : Math.max(at(i + 1, j), at(i, j + 1));
    }
  }
  const kept = new Set<string>();
  let [i, j] = [0, 0];
  while (i < before.length && j < after.length) {
    const id = before[i] ?? "";
    if (id === after[j]) {
      kept.add(id);
      i += 1;
      j += 1;
    } else if (at(i, j + 1) >= at(i + 1, j)) j += 1;
    else i += 1;
  }
  return kept;
}

/**
 * The changes from one state of a list to the next: those of its boxes, a box moved across the divider of both states,
 * and the end a removed box was nearer to among all the items, counted ones too.
 */
export function listChanges(before: ListState, after: ListState): BoxChanges {
  const boxes = (state: ListState) => state.items.filter((item) => !isRun(item)) as ScenarioBox[];
  const changes = boxChanges(boxes(before), boxes(after));
  // A divider that comes or goes moves no box.
  const divided = before.divider !== undefined && after.divider !== undefined;
  const crossed = boxes(after)
    .map(boxId)
    .filter(
      (id) =>
        divided &&
        !changes.moved.includes(id) &&
        side(before, id) !== undefined &&
        side(before, id) !== side(after, id),
    );
  const removed = changes.removed.map(({ box }) => {
    const index = before.items.indexOf(box);
    return { box, at: index < before.items.length / 2 ? ("start" as const) : ("end" as const) };
  });
  return { ...changes, moved: [...changes.moved, ...crossed], removed };
}

/** Which part of the divided list the box is in: 0 before the divider, 1 after it. */
function side(state: ListState, id: string): 0 | 1 | undefined {
  const index = state.items.findIndex((item) => !isRun(item) && boxId(item) === id);
  if (index < 0 || state.divider === undefined) return undefined;
  return index >= state.divider ? 1 : 0;
}

/** The names of the values whose text the step changed. */
export function changedValues(
  before: Record<string, string> | undefined,
  after: Record<string, string> | undefined,
): string[] {
  return Object.entries(after ?? {})
    .filter(([name, text]) => before !== undefined && before[name] !== text)
    .map(([name]) => name);
}

/** The changes of each row of boxes from one state to the next, row by row. */
export function rowChanges(before: BoxesState, after: BoxesState): BoxChanges[] {
  return after.rows.map((row, place) => boxChanges(before.rows[place]?.boxes ?? [], row.boxes));
}

function changesByStep<State>(scenario: Scenario<State>, of: (before: State, after: State) => BoxChanges[]) {
  const states = [scenario.start, ...scenario.steps.map((step) => step.state)];
  return scenario.steps.map((step, at) => of(states[at] ?? scenario.start, step.state));
}

/** The steps that add, remove or move a box when the words have no mark for it, as errors (`where` names the model). */
export function unsaidChanges(set: ScenarioSet, where: string): string[] {
  if (set.draw === "stack") return [];
  const { words } = set;
  const byScenario =
    set.draw === "list"
      ? set.scenarios.map((scenario) => changesByStep(scenario, (before, after) => [listChanges(before, after)]))
      : set.scenarios.map((scenario) => changesByStep(scenario, rowChanges));
  return byScenario.flatMap((steps, index) =>
    steps.flatMap((found, at) =>
      (["added", "removed", "moved"] as const)
        .filter((kind) => words[kind] === undefined && found.some((changes) => changes[kind].length > 0))
        .map((kind) => `${where} scenarios ${index} steps ${at}: a box is ${kind}, but the words have no ${kind}`),
    ),
  );
}
