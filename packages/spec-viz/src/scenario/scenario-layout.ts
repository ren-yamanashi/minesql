import type { StackScenarios } from "../../extract/scenarios.ts";

/** Where the parts of a scenario go in the grid of its drawing: its columns, and the column the state is drawn in. */
export interface ScenarioPlace {
  columns: string;
  stateColumn: number | string;
}

/** The widths in rem of the axis of the state, of the narrowest column of a step, and of the gap between columns. */
export const scenarioWidths = { axis: 6.5, column: 7.5, gap: 0.375 } as const;

/**
 * Whether the start and `steps` steps fit side by side in `width` px, where a rem is `rem` px, after the axis of a state
 * drawn above one step (`wide` false): a step narrower than its column would cut its words.
 */
export function stepsSideBySide(width: number, steps: number, rem: number, wide = false): boolean {
  const { axis, column, gap } = scenarioWidths;
  const before = wide ? -gap : axis;
  return width >= (before + (steps + 1) * column + (steps + 1) * gap) * rem;
}

/**
 * The grid of a scenario of `steps` steps after `at` of them: the axis of the state, then a column for the start and
 * one for each step, with the state drawn above the step it follows. When they do not fit side by side (`down`), the
 * steps run down below the state instead, and the state keeps its place beside the axis. A state that spans the row
 * (`wide`) has no axis and stays above all the steps.
 */
export function scenarioPlace(steps: number, at: number, down: boolean, wide = false): ScenarioPlace {
  if (wide) return { columns: down ? "minmax(0, 1fr)" : `repeat(${steps + 1}, minmax(0, 1fr))`, stateColumn: "1 / -1" };
  if (down) return { columns: "var(--scenario-axis) minmax(0, 1fr)", stateColumn: 2 };
  return { columns: `var(--scenario-axis) repeat(${steps + 1}, minmax(0, 1fr))`, stateColumn: at + 2 };
}

/**
 * The most blocks a stack of the scenarios holds at once, and one more for a block popped above it: the stack's room,
 * kept the same through the steps so that the drawing does not move.
 */
export function stackRoom(set: StackScenarios): number {
  const states = set.scenarios.flatMap((scenario) => [scenario.start, ...scenario.steps.map((step) => step.state)]);
  return Math.max(0, ...states.map((state) => state.length)) + 1;
}
