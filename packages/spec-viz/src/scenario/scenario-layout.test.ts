import { describe, expect, it } from "vite-plus/test";
import type { StackScenarios } from "../../extract/scenarios.ts";
import { scenarioPlace, stackRoom, stepsSideBySide } from "./scenario-layout.ts";

describe("scenarioPlace", () => {
  it("gives the start and each step a column after the axis, and draws the state above the step it follows", () => {
    // WHEN
    const result = [scenarioPlace(3, 0, false), scenarioPlace(3, 2, false)];

    // THEN
    expect(result).toEqual([
      { columns: "var(--scenario-axis) repeat(4, minmax(0, 1fr))", stateColumn: 2 },
      { columns: "var(--scenario-axis) repeat(4, minmax(0, 1fr))", stateColumn: 4 },
    ]);
  });

  it("keeps the state beside the axis when the steps run down", () => {
    // WHEN
    const result = scenarioPlace(3, 2, true);

    // THEN
    expect(result).toEqual({ columns: "var(--scenario-axis) minmax(0, 1fr)", stateColumn: 2 });
  });

  it("draws a state that spans the row across every column, without an axis, whether the steps run side by side or down", () => {
    // WHEN
    const result = [scenarioPlace(3, 2, false, true), scenarioPlace(3, 2, true, true)];

    // THEN
    expect(result).toEqual([
      { columns: "repeat(4, minmax(0, 1fr))", stateColumn: "1 / -1" },
      { columns: "minmax(0, 1fr)", stateColumn: "1 / -1" },
    ]);
  });
});

describe("stepsSideBySide", () => {
  it("fits the steps when the width holds the axis and a column and a gap for the start and each step", () => {
    // GIVEN: the axis 6.5rem, then 8 columns of 7.5rem and 8 gaps of 0.375rem, 69.5rem in all
    const needed = 69.5 * 16;

    // WHEN
    const result = [stepsSideBySide(needed, 7, 16), stepsSideBySide(needed - 1, 7, 16), stepsSideBySide(needed, 8, 16)];

    // THEN
    expect(result).toEqual([true, false, false]);
  });

  it("fits the steps of a state that spans the row in a column for the start and each step, with gaps between them", () => {
    // GIVEN: 5 columns of 7.5rem and 4 gaps of 0.375rem, 39rem in all
    const needed = 39 * 16;

    // WHEN
    const result = [stepsSideBySide(needed, 4, 16, true), stepsSideBySide(needed - 1, 4, 16, true)];

    // THEN
    expect(result).toEqual([true, false]);
  });
});

describe("stackRoom", () => {
  it("is the most blocks of any state of any scenario, the start included, and one more", () => {
    // GIVEN
    const block = { status: "s" };
    const set = {
      draw: "stack",
      scenarios: [
        { name: "a", start: [block, block, block], steps: [{ action: "x", state: [] }] },
        { name: "b", start: [], steps: [{ action: "x", state: [block] }] },
      ],
    } as unknown as StackScenarios;

    // WHEN
    const result = stackRoom(set);

    // THEN
    expect(result).toBe(4);
  });
});
