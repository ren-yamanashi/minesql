import { describe, expect, it } from "vite-plus/test";
import { grantQueue, lruList, scenarioOf } from "./scenario-fixture.test-helper.ts";
import { parseScenarios } from "./scenarios.ts";

const words = {
  top: "内側",
  bottom: "外側",
  empty: "なし",
  pushed: "積んだ",
  popped: "取り出した",
  marked: "失敗状態",
};
const scenario = {
  name: "`no_error` の中の `no_error`",
  point: "内側の失敗は外側にも伝わる",
  start: [],
  steps: [
    { action: "`Expect.Open` (no_error)", result: "`Ok`", state: [{ label: "no_error", status: "失敗状態でない" }] },
    { action: "`Expect.Close`", state: [] },
  ],
};
const source = (value: unknown) => JSON.stringify(value);

describe("parseScenarios", () => {
  it("reads the way of drawing, its words, and the scenarios with their steps", () => {
    // WHEN
    const result = parseScenarios(source({ draw: "stack", stack: words, scenarios: [scenario] }), "m/x.md");

    // THEN
    expect(result).toEqual({
      draw: "stack",
      words,
      scenarios: [
        {
          name: "`no_error` の中の `no_error`",
          point: "内側の失敗は外側にも伝わる",
          start: [],
          steps: [
            {
              action: "`Expect.Open` (no_error)",
              result: "`Ok`",
              state: [{ label: "no_error", status: "失敗状態でない" }],
            },
            { action: "`Expect.Close`", state: [] },
          ],
        },
      ],
    });
  });

  it("reads a scenario without a point", () => {
    // GIVEN
    const { point: _point, ...plain } = scenario;

    // WHEN
    const result = parseScenarios(source({ draw: "stack", stack: words, scenarios: [plain] }), "m/x.md");

    // THEN
    expect(result.scenarios[0]).not.toHaveProperty("point");
  });

  it("throws for text that is not JSON, and for a way of drawing the site does not have", () => {
    // WHEN
    // THEN
    expect(() => parseScenarios("{ draw: stack }", "m/x.md")).toThrow("m/x.md: not JSON");
    expect(() => parseScenarios(source({ draw: "tree", tree: {}, scenarios: [scenario] }), "m/x.md")).toThrow(
      "m/x.md draw: tree is not a way the site draws (stack, boxes, list)",
    );
    expect(() => parseScenarios(source({ draw: "toString", scenarios: [scenario] }), "m/x.md")).toThrow(
      "m/x.md draw: toString is not a way the site draws",
    );
  });

  it("throws for words of another way, no scenario, a scenario without steps, and two scenarios of one name", () => {
    // GIVEN
    const of = (scenarios: unknown[]) => source({ draw: "stack", stack: words, scenarios });

    // WHEN
    // THEN
    expect(() => parseScenarios(source({ draw: "stack", list: words, scenarios: [scenario] }), "x")).toThrow(
      "x: unknown keys list",
    );
    expect(() => parseScenarios(of([]), "x")).toThrow("x scenarios: not a list of scenarios");
    expect(() => parseScenarios(of([{ ...scenario, steps: [] }]), "x")).toThrow(
      "x scenarios 0 steps: not a list of steps",
    );
    expect(() => parseScenarios(of([scenario, scenario]), "x")).toThrow(
      "x scenarios: more than one is named `no_error` の中の `no_error`",
    );
  });

  it("throws for a step without a state, a step with an unknown key, and a state the way cannot read", () => {
    // GIVEN
    const step = (value: unknown) =>
      source({ draw: "stack", stack: words, scenarios: [{ ...scenario, steps: [value] }] });

    // WHEN
    // THEN
    expect(() => parseScenarios(step({ action: "a" }), "x")).toThrow("x scenarios 0 steps 0: no state");
    expect(() => parseScenarios(step({ action: "a", state: [], note: "n" }), "x")).toThrow(
      "x scenarios 0 steps 0: unknown keys note",
    );
    expect(() => parseScenarios(step({ action: "a", state: {} }), "x")).toThrow(
      "x scenarios 0 steps 0 state: not a list of blocks from the bottom",
    );
  });

  it("reads states drawn as rows of boxes and as a list, with the words of each way", () => {
    // GIVEN
    const boxes = source({ draw: "boxes", boxes: grantQueue.words, scenarios: [scenarioOf(grantQueue.states)] });
    const list = source({ draw: "list", list: lruList.words, scenarios: [scenarioOf(lruList.states)] });

    // WHEN
    const result = [parseScenarios(boxes, "m/b.md"), parseScenarios(list, "m/l.md")];

    // THEN
    expect(result).toEqual([
      { draw: "boxes", words: grantQueue.words, scenarios: [scenarioOf(grantQueue.states)] },
      { draw: "list", words: lruList.words, scenarios: [scenarioOf(lruList.states)] },
    ]);
  });

  it("throws, naming the scenario, when the states of a scenario do not agree with each other or the words", () => {
    // GIVEN
    const [start, ...steps] = lruList.states;
    const empty = { ...scenarioOf([{ items: [] }, { items: [{ name: "A" }] }]), name: "空から" };
    const without = { ...scenarioOf([start, ...steps.map(({ items }) => ({ items }))]), name: "値なし" };
    const of = (scenarios: unknown[]) => source({ draw: "list", list: lruList.words, scenarios });

    // WHEN
    // THEN
    expect(() => parseScenarios(of([scenarioOf(lruList.states), empty]), "x")).toThrow(
      "x scenarios 1: a state is empty, but the words have no empty",
    );
    expect(() => parseScenarios(of([without]), "x")).toThrow(
      "x scenarios 0 steps 0 state: the values are not those of the start",
    );
  });
});
