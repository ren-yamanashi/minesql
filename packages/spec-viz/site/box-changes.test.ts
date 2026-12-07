import { describe, expect, it } from "vite-plus/test";
import {
  flushList,
  grantQueue,
  lockQueue,
  lruList,
  renamedTables,
  scenarioOf,
  undoRecords,
} from "../extract/scenario-fixture.test-helper.ts";
import type { BoxesState } from "../extract/scenario-boxes.ts";
import type { ListState } from "../extract/scenario-list.ts";
import { boxChanges, changedValues, listChanges, noChanges, rowChanges, unsaidChanges } from "./box-changes.ts";

const step = <State>(states: State[], at: number): [State, State] => [states[at - 1] as State, states[at] as State];

describe("boxChanges", () => {
  it("finds a box renamed while it stays the same box (its id)", () => {
    // GIVEN
    const [before, after] = step(renamedTables.states, 1);

    // WHEN
    const result = rowChanges(before, after);

    // THEN
    expect(result).toEqual([{ added: [], moved: [], renamed: ["a"], newTags: {}, removed: [] }]);
  });

  it("finds a box added at the end, and the tags new to a box it kept", () => {
    // WHEN
    const result = [rowChanges(...step(lockQueue.states, 2)), rowChanges(...step(undoRecords.states, 1))];

    // THEN
    expect(result).toEqual([
      [{ added: ["T2"], moved: [], renamed: [], newTags: {}, removed: [] }],
      [{ added: ["2"], moved: [], renamed: [], newTags: {}, removed: [] }],
    ]);
    expect(rowChanges(...step(undoRecords.states, 2))[0]?.newTags).toEqual({ 2: ["戻した"] });
  });

  it("finds a box removed from the front, drawn beyond the start", () => {
    // WHEN
    const result = rowChanges(...step(grantQueue.states, 1));

    // THEN
    expect(result[0]?.removed).toEqual([{ box: { name: "T1", tags: ["付与済み"] }, at: "start" }]);
  });

  it("finds the box taken to the front as the one that moved, with its new tag, row by row", () => {
    // WHEN
    const result = rowChanges(...step(grantQueue.states, 3));

    // THEN
    expect(result).toEqual([
      { added: [], moved: ["T3"], renamed: [], newTags: { T3: ["付与済み"] }, removed: [] },
      { added: [], moved: [], renamed: [], newTags: { T3: ["済み"] }, removed: [] },
    ]);
  });

  it("finds the box taken to the back as the one that moved, and a box removed from the back", () => {
    // GIVEN
    const box = (name: string) => ({ name });

    // WHEN
    const result = [
      boxChanges([box("A"), box("B"), box("C")], [box("B"), box("C"), box("A")]),
      boxChanges([box("A"), box("B"), box("C")], [box("A"), box("B")]),
    ];

    // THEN
    expect(result.map((changes) => changes.moved)).toEqual([["A"], []]);
    expect(result[1]?.removed).toEqual([{ box: box("C"), at: "end" }]);
  });

  it("finds no change between equal states", () => {
    // GIVEN
    const state = grantQueue.states[3] as BoxesState;

    // WHEN
    const result = rowChanges(state, structuredClone(state));

    // THEN
    expect(result).toEqual([noChanges, noChanges]);
  });
});

describe("listChanges", () => {
  it("finds a box removed from the tail among counted items, and a box added in the old part", () => {
    // GIVEN
    const before: ListState = lruList.states[1] as ListState;
    const after: ListState = { items: [{ count: 303 }, { name: "P" }, { count: 208 }], divider: 1 };

    // WHEN
    const result = listChanges(before, after);

    // THEN
    expect(result).toEqual({
      added: ["P"],
      moved: [],
      renamed: [],
      newTags: {},
      removed: [{ box: { name: "A" }, at: "end" }],
    });
  });

  it("finds a box moved across the divider though its order among the boxes is kept", () => {
    // WHEN
    const result = listChanges(...step(lruList.states, 3));

    // THEN
    expect(result.moved).toEqual(["P"]);
  });

  it("moves no box when the divider is set", () => {
    // WHEN
    const result = listChanges(...step(lruList.states, 1));

    // THEN
    expect(result).toEqual(noChanges);
  });

  it("finds boxes put at the head and a box taken out of the tail", () => {
    // WHEN
    const result = [listChanges(...step(flushList.states, 2)), listChanges(...step(flushList.states, 3))];

    // THEN
    expect(result.map((changes) => changes.added)).toEqual([["ページ 2"], []]);
    expect(result[1]?.removed).toEqual([{ box: { name: "ページ 1", tags: ["最初の変更の LSN 100"] }, at: "end" }]);
  });
});

describe("changedValues", () => {
  it("names the values whose text changed, and none before the first step", () => {
    // WHEN
    const result = [
      changedValues({ フリーリスト: "8192", 追い出した回数: "0" }, { フリーリスト: "8192", 追い出した回数: "1" }),
      changedValues(undefined, { フリーリスト: "8192" }),
      changedValues(undefined, undefined),
    ];

    // THEN
    expect(result).toEqual([["追い出した回数"], [], []]);
  });
});

describe("unsaidChanges", () => {
  it("finds nothing when the words mark every change the steps make", () => {
    // WHEN
    const result = [
      unsaidChanges({ draw: "boxes", words: grantQueue.words, scenarios: [scenarioOf(grantQueue.states)] }, "m"),
      unsaidChanges({ draw: "list", words: lruList.words, scenarios: [scenarioOf(lruList.states)] }, "m"),
      unsaidChanges({ draw: "boxes", words: {}, scenarios: [scenarioOf(renamedTables.states)] }, "m"),
    ];

    // THEN
    expect(result).toEqual([[], [], []]);
  });

  it("lists the steps that add, remove or move a box without a word for it", () => {
    // GIVEN
    const words = { head: "先頭", tail: "末尾", unit: "ブロック", divider: "境目" };

    // WHEN
    const result = [
      unsaidChanges({ draw: "boxes", words: {}, scenarios: [scenarioOf(grantQueue.states)] }, "m"),
      unsaidChanges({ draw: "list", words, scenarios: [scenarioOf(lruList.states)] }, "m"),
    ];

    // THEN
    expect(result).toEqual([
      [
        "m scenarios 0 steps 0: a box is removed, but the words have no removed",
        "m scenarios 0 steps 1: a box is added, but the words have no added",
        "m scenarios 0 steps 2: a box is moved, but the words have no moved",
      ],
      [
        "m scenarios 0 steps 1: a box is added, but the words have no added",
        "m scenarios 0 steps 1: a box is removed, but the words have no removed",
        "m scenarios 0 steps 2: a box is moved, but the words have no moved",
      ],
    ]);
  });
});
