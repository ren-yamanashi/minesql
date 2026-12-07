import { describe, expect, it } from "vite-plus/test";
import type { Scenario } from "../../extract/scenarios.ts";
import { scenarioStatus, stateAt } from "./walk.ts";

const scenario: Scenario<string[]> = {
  name: "入れ子",
  start: ["a"],
  steps: [
    { action: "1", state: ["a", "b"] },
    { action: "2", state: [] },
  ],
};

describe("stateAt", () => {
  it("gives the state before the first step at 0, and the state after each step after it", () => {
    // WHEN
    const result = [0, 1, 2].map((at) => stateAt(scenario, at));

    // THEN
    expect(result).toEqual([["a"], ["a", "b"], []]);
  });
});

describe("scenarioStatus", () => {
  it("says nothing before the first step, the step in between, and the end after the last", () => {
    // GIVEN
    const words = { step: "Step {n} of {count}", ended: "Reached the end" };

    // WHEN
    const result = [0, 1, 2].map((at) => scenarioStatus(at, 2, words));

    // THEN
    expect(result).toEqual(["", "Step 1 of 2", "Reached the end"]);
  });
});
