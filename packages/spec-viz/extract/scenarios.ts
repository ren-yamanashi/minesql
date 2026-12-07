import { isRecord, text } from "../c4/yaml-values.ts";
import { type StackBlock, type StackWords, stackState, stackWords } from "./scenario-stack.ts";

/** A step of a scenario: what happens (`action`), what comes back (`result`), and the state after it. */
export interface ScenarioStep<State> {
  action: string;
  result?: string;
  state: State;
}

/** A scenario: its name, what it shows (`point`), the state before its first step, and its steps. Texts are Markdown. */
export interface Scenario<State> {
  name: string;
  point?: string;
  start: State;
  steps: ScenarioStep<State>[];
}

/** The scenarios of a model whose states are drawn as a stack. */
export interface StackScenarios {
  draw: "stack";
  words: StackWords;
  scenarios: Scenario<StackBlock[]>[];
}

/** The scenarios of a model, by how their states are drawn (`draw`). */
export type ScenarioSet = StackScenarios;

type Draw = ScenarioSet["draw"];
type Of<D extends Draw> = Extract<ScenarioSet, { draw: D }>;
type StateOf<D extends Draw> = Of<D>["scenarios"][number]["start"];

/** How each way of drawing reads its words and a state. A new way adds its reader here and its drawing in the site. */
const ways: { [D in Draw]: { words: (value: unknown, where: string) => Of<D>["words"]; state: Reader<StateOf<D>> } } = {
  stack: { words: stackWords, state: stackState },
};

type Reader<State> = (value: unknown, where: string) => State;

/**
 * Reads the scenarios of a model: JSON with `draw` (a way of drawing the states), the words of that way under its name,
 * and `scenarios`. Throws when it is not of this form, names a way the site cannot draw, or has no scenario, a scenario
 * without steps, or two scenarios of one name.
 */
export function parseScenarios(source: string, where: string): ScenarioSet {
  let value: unknown;
  try {
    value = JSON.parse(source);
  } catch (error) {
    throw new Error(`${where}: not JSON (${error instanceof Error ? error.message : String(error)})`, { cause: error });
  }
  if (!isRecord(value)) throw new Error(`${where}: not a mapping`);
  const draw = value["draw"];
  if (typeof draw !== "string" || !Object.hasOwn(ways, draw)) {
    throw new Error(`${where} draw: ${String(draw)} is not a way the site draws (${Object.keys(ways).join(", ")})`);
  }
  const way = ways[draw as Draw];
  checkKeys(value, ["draw", draw, "scenarios"], [], where);
  const list = value["scenarios"];
  if (!Array.isArray(list) || list.length === 0) throw new Error(`${where} scenarios: not a list of scenarios`);
  const scenarios = list.map((scenario, index) => readScenario(scenario, way.state, `${where} scenarios ${index}`));
  const names = scenarios.map((scenario) => scenario.name);
  const twice = names.filter((name, index) => names.indexOf(name) !== index);
  if (twice.length > 0) throw new Error(`${where} scenarios: more than one is named ${twice.join(", ")}`);
  return { draw: draw as Draw, words: way.words(value[draw], `${where} ${draw}`), scenarios };
}

function readScenario<State>(value: unknown, state: Reader<State>, where: string): Scenario<State> {
  checkKeys(value, ["name", "start", "steps"], ["point"], where);
  const steps = value["steps"];
  if (!Array.isArray(steps) || steps.length === 0) throw new Error(`${where} steps: not a list of steps`);
  const point = value["point"];
  return {
    name: text(value["name"], `${where} name`),
    ...(point === undefined ? {} : { point: text(point, `${where} point`) }),
    start: state(value["start"], `${where} start`),
    steps: steps.map((step, index) => {
      const at = `${where} steps ${index}`;
      checkKeys(step, ["action", "state"], ["result"], at);
      const result = step["result"];
      return {
        action: text(step["action"], `${at} action`),
        ...(result === undefined ? {} : { result: text(result, `${at} result`) }),
        state: state(step["state"], `${at} state`),
      };
    }),
  };
}

function checkKeys(
  value: unknown,
  required: string[],
  optional: string[],
  where: string,
): asserts value is Record<string, unknown> {
  if (!isRecord(value)) throw new Error(`${where}: not a mapping`);
  const unknownKeys = Object.keys(value).filter((key) => !required.includes(key) && !optional.includes(key));
  if (unknownKeys.length > 0) throw new Error(`${where}: unknown keys ${unknownKeys.join(", ")}`);
  const missing = required.filter((key) => value[key] === undefined);
  if (missing.length > 0) throw new Error(`${where}: no ${missing.join(", ")}`);
}
