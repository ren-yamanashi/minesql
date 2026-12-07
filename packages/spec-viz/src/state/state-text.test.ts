import { readFileSync } from "node:fs";
import { describe, expect, it } from "vite-plus/test";
import type { StateTransition } from "../../extract/state-diagram.ts";
import type { PageStateDiagram } from "../../site/states.ts";
import { parseUiTexts } from "../../site/ui-texts.ts";
import { stateHint, stateText, stateWords } from "./state-text.ts";

const words = parseUiTexts(readFileSync(new URL("../../texts/ui/controls.yaml", import.meta.url), "utf8"), "ui").states;

const transitions: StateTransition[] = [
  { id: "edge0", from: "root_start", to: "a", label: "受け付け" },
  { id: "edge1", from: "a", to: "b", label: "X / Y" },
  { id: "edge2", from: "b", to: "root_end", label: "" },
];

const diagram: PageStateDiagram = {
  id: "c.md#状態",
  title: "接続の状態",
  at: 1,
  states: [{ id: "a", name: "受付済み", meaning: ["`a` の後", "細目 <1>"] }, { id: "b" }],
  start: "root_start",
  end: "root_end",
  transitions,
  rows: [{ state: "a", into: transitions[0] as StateTransition, toSink: transitions[1] as StateTransition }],
  sink: "b",
  tail: [],
  finish: transitions[2] as StateTransition,
  note: { text: "一行目の二行目", from: 0 },
};

describe("stateWords", () => {
  it("calls a state by the name the specification gives it with its id, or by its id alone", () => {
    // WHEN
    const named = stateWords(diagram.states, words);

    // THEN
    expect([named("a"), named("b")]).toEqual(["受付済み (a)", "b"]);
  });
});

describe("stateHint", () => {
  it("gives a state with a meaning a hint of the meaning and its nested items as a list, and none to a state without one", () => {
    // WHEN
    const result = diagram.states.map((state) => stateHint(diagram.id, state, `名 ${state.id}`));

    // THEN
    expect(result).toEqual([
      { id: "c.md#状態#a", title: "名 a", html: "<p><code>a</code> の後</p><ul><li>細目 &lt;1&gt;</li></ul>" },
      undefined,
    ]);
  });
});

describe("stateText", () => {
  it("reads the states with their meanings without code marks, the transitions from the start to the end with their labels, and the note on the sink", () => {
    // WHEN
    const result = stateText(diagram, stateWords(diagram.states, words), words);

    // THEN
    expect(result.map((group) => [group.heading, group.items.map((item) => item.text)])).toEqual([
      ["States", ["受付済み (a): a の後 細目 <1>", "b"]],
      ["Transitions", ["the start to 受付済み (a): 受け付け", "受付済み (a) to b: X / Y", "b to the end"]],
      ["Notes", ["Note on b: 一行目の二行目"]],
    ]);
  });

  it("reads the states in the order drawn, the path, the sink and the states after it, whatever order the diagram names them in", () => {
    // GIVEN: input(PageStateDiagram)
    const named: PageStateDiagram = {
      ...diagram,
      states: [{ id: "closed" }, { id: "b" }, { id: "a" }],
      tail: [{ state: "closed", into: transitions[2] as StateTransition }],
    };

    // WHEN
    const result = stateText(named, (state) => state, words);

    // THEN
    expect(result[0]?.items.map((item) => item.key)).toEqual(["a", "b", "closed"]);
  });
});

describe("stateText of a diagram without a sink", () => {
  it("reads the states of the path only, and no note", () => {
    // GIVEN
    const back: StateTransition = { id: "edge9", from: "b", to: "a", label: "削除" };
    const { sink: _sink, note: _note, ...rest } = diagram;
    const sinkless: PageStateDiagram = {
      ...rest,
      transitions: [...transitions, back],
      rows: [
        { state: "a", into: transitions[0] as StateTransition },
        { state: "b", into: transitions[1] as StateTransition, back },
      ],
    };

    // WHEN
    const result = stateText(sinkless, (state) => state, words);

    // THEN
    expect(result[0]?.items.map((item) => item.key)).toEqual(["a", "b"]);
    expect(result[2]?.items).toEqual([]);
  });
});
