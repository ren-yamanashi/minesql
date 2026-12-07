import { describe, expect, it } from "vite-plus/test";
import type { StateDiagram, StateTransition } from "../extract/state-diagram.ts";
import { type StateLayout, stateLayout } from "./state-layout.ts";

const edge = (id: string, from: string, to: string, label = ""): StateTransition => ({ id, from, to, label });

const start = edge("e0", "S", "a", "受け付け");
const next = edge("e1", "a", "b", "処理");
const aToSink = edge("e2", "a", "z", "切断");
const loop = edge("e3", "b", "b", "繰り返し");
const bToSink = edge("e4", "b", "z", "タイムアウト");
const after = edge("e5", "z", "closed", "後始末");
const finish = edge("e6", "closed", "E");

const diagram: StateDiagram = {
  states: ["a", "b", "z", "closed"],
  start: "S",
  end: "E",
  transitions: [start, next, aToSink, loop, bToSink, after, finish],
  notes: [{ state: "z", text: "どの状態\nからも" }],
};

describe("stateLayout", () => {
  it("lays the path out as rows with their loops and transitions to the sink, the states after the sink as its tail, and the note from the row named", () => {
    // GIVEN: output(StateLayout)
    const expected: StateLayout = {
      rows: [
        { state: "a", into: start, toSink: aToSink },
        { state: "b", into: next, loops: [loop], toSink: bToSink },
      ],
      sink: "z",
      tail: [{ state: "closed", into: after }],
      finish,
      note: { text: "どの状態からも", from: 1 },
    };

    // WHEN
    const result = stateLayout(diagram, { path: ["a", "b"], sink: "z", noteFrom: "b" });

    // THEN
    expect(result).toEqual(expected);
  });

  it("returns why it cannot: a state placed twice or not in the diagram, a path without a transition between its states, and noteFrom out of the path", () => {
    // WHEN
    const result = stateLayout(diagram, { path: ["b", "a", "x", "z"], sink: "z", noteFrom: "c" });

    // THEN
    expect(result).toEqual({
      errors: [
        "x is not a state of the diagram",
        "z is placed twice",
        "no transition from S to b",
        "no transition from b to a",
        "no transition from a to x",
        "no transition from x to z",
        "the transition from S to a is not placed",
        "the transition from a to b is not placed",
        "the transition from a to z is not placed",
        "the transition from b to b is not placed",
        "the transition from b to z is not placed",
        "noteFrom c is not in the path",
      ],
    });
  });

  it("returns why it cannot when the sink leads two ways or a note is on another state", () => {
    // GIVEN: input(StateDiagram)
    const branching: StateDiagram = {
      ...diagram,
      transitions: [...diagram.transitions, edge("e7", "z", "a", "再接続")],
      notes: [{ state: "a", text: "注" }],
    };

    // WHEN
    const result = stateLayout(branching, { path: ["a", "b"], sink: "z" });

    // THEN
    expect(result).toEqual({
      errors: [
        "z has more than one transition after z",
        "closed is not placed",
        "the transition from z to closed is not placed",
        "the transition from closed to E is not placed",
        "the transition from z to a is not placed",
        "the note on a is not placed",
      ],
    });
  });
});

describe("stateLayout without a sink", () => {
  const empty = edge("f0", "S", "none", "起動");
  const missed = edge("f1", "none", "none", "照合 (失敗する)");
  const filled = edge("f2", "none", "cached", "登録");
  const kept = edge("f3", "cached", "cached", "照合");
  const cleared = edge("f4", "cached", "none", "削除");
  const replaced = edge("f5", "cached", "cached", "置き換え");
  const cache: StateDiagram = {
    states: ["none", "cached"],
    start: "S",
    transitions: [empty, missed, filled, kept, cleared, replaced],
    notes: [],
  };

  it("lays the path out as rows with their loops in the diagram's order and the transition back to a state before them", () => {
    // WHEN
    const result = stateLayout(cache, { path: ["none", "cached"] });

    // THEN
    expect(result).toEqual({
      rows: [
        { state: "none", into: empty, loops: [missed] },
        { state: "cached", into: filled, loops: [kept, replaced], back: cleared },
      ],
      tail: [],
    } satisfies StateLayout);
  });

  it("returns why it cannot when a transition goes forward past the next state or a note has no sink to be on", () => {
    // GIVEN: input(StateDiagram)
    const skipping: StateDiagram = {
      states: ["a", "b", "c"],
      start: "S",
      transitions: [edge("g0", "S", "a"), edge("g1", "a", "b"), edge("g2", "b", "c"), edge("g3", "a", "c")],
      notes: [{ state: "a", text: "注" }],
    };

    // WHEN
    const result = stateLayout(skipping, { path: ["a", "b", "c"] });

    // THEN
    expect(result).toEqual({
      errors: ["the transition from a to c is not placed", "the note on a is not placed"],
    });
  });

  it("does not place a transition back along the path in a diagram with a sink, where the sink's band takes its place", () => {
    // WHEN
    const result = stateLayout({ ...cache, states: ["none", "cached", "z"] }, { path: ["none", "cached"], sink: "z" });

    // THEN
    expect(result).toEqual({ errors: ["the transition from cached to none is not placed"] });
  });
});
