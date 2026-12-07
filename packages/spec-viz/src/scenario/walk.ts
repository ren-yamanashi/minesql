import type { Scenario } from "../../extract/scenarios.ts";
import { fill } from "../../site/ui-texts.ts";

/** The state of the scenario after `at` steps: the state before its first step when `at` is 0. */
export function stateAt<State>(scenario: Scenario<State>, at: number): State {
  return at === 0 ? scenario.start : (scenario.steps[at - 1]?.state ?? scenario.start);
}

/** Where the playback stands after `at` of `count` steps: nothing before the first, and the end after the last. */
export function scenarioStatus(at: number, count: number, words: { step: string; ended: string }): string {
  if (at === 0) return "";
  if (at >= count) return words.ended;
  return fill(words.step, { n: at, count });
}
