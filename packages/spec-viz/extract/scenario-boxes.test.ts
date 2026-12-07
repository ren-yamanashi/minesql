import { describe, expect, it } from "vite-plus/test";
import { boxesState, boxesWords, checkBoxesScenario } from "./scenario-boxes.ts";
import { grantQueue, lockQueue, renamedTables, undoRecords } from "./scenario-fixture.test-helper.ts";

describe("boxesState", () => {
  it.each([
    ["tables renamed pair by pair", renamedTables],
    ["a queue of locks with the tags of its record", lockQueue],
    ["a queue and the order of its waiting locks", grantQueue],
    ["undo log records with the savepoint", undoRecords],
  ])("reads %s", (_name, form) => {
    // GIVEN
    const values = form.states.map((state) => JSON.parse(JSON.stringify(state)) as unknown);

    // WHEN
    const result = values.map((value, index) => boxesState(value, `state ${index}`));

    // THEN
    expect(result).toEqual(form.states);
  });

  it("throws for no rows, a row of no name beside another, and a row not of the form", () => {
    // WHEN
    // THEN
    expect(() => boxesState({ rows: [] }, "s")).toThrow("s rows: not a list of rows");
    expect(() => boxesState({ rows: [{ name: "a", boxes: [] }, { boxes: [] }] }, "s")).toThrow(
      "s rows 1: no name, beside another row",
    );
    expect(() => boxesState({ rows: [{ boxes: [], top: "x" }] }, "s")).toThrow("s rows 0: unknown keys top");
    expect(() => boxesState({ rows: [{ boxes: [] }], stack: [] }, "s")).toThrow("s: unknown keys stack");
  });
});

describe("boxesWords", () => {
  it("reads the words written, all of which may be left out", () => {
    // WHEN
    const result = [boxesWords({}, "w"), boxesWords(grantQueue.words, "w")];

    // THEN
    expect(result).toEqual([{}, grantQueue.words]);
    expect(() => boxesWords({ pushed: "積んだ" }, "w")).toThrow("w: unknown keys pushed");
  });
});

describe("checkBoxesScenario", () => {
  it("passes the states of each form", () => {
    // WHEN
    // THEN
    for (const { words, states } of [renamedTables, lockQueue, grantQueue, undoRecords]) {
      const [start, ...steps] = states;
      if (start) expect(() => checkBoxesScenario(words, start, steps, "m")).not.toThrow();
    }
  });

  it("throws for a step whose rows are not those of the start, and an empty row without its word", () => {
    // GIVEN
    const start = { rows: [{ name: "a", boxes: [] }] };

    // WHEN
    // THEN
    expect(() => checkBoxesScenario({ empty: "空" }, start, [{ rows: [{ name: "b", boxes: [] }] }], "m")).toThrow(
      "m steps 0 state: the rows are not those of the start",
    );
    expect(() => checkBoxesScenario({}, start, [start], "m")).toThrow("m: a row is empty, but the words have no empty");
  });

  it("throws for a step whose values are not those of the start", () => {
    // GIVEN
    const start = { rows: [{ boxes: [{ name: "0" }] }], values: { a: "1" } };

    // WHEN
    // THEN
    expect(() => checkBoxesScenario({}, start, [{ rows: start.rows }], "m")).toThrow(
      "m steps 0 state: the values are not those of the start",
    );
  });
});
