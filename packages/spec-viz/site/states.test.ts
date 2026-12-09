import { describe, expect, it } from "vite-plus/test";
import type { StateTexts } from "../c4/texts.ts";
import type { FlowGroup } from "../extract/process-flows.ts";
import type { StateTransition } from "../extract/state-diagram.ts";
import {
  generatedStateTexts,
  groupStates,
  namedState,
  type PageState,
  type PageStateDiagram,
  stateTextErrors,
} from "./states.ts";

const transitions: StateTransition[] = [
  { id: "edge0", from: "root_start", to: "a", label: "" },
  { id: "edge1", from: "a", to: "z", label: "X / Y" },
  { id: "edge2", from: "z", to: "closed", label: "後始末" },
  { id: "edge3", from: "closed", to: "root_end", label: "" },
];

const group: FlowGroup = {
  flows: [],
  unread: [],
  sequences: [],
  unreadSequences: [],
  states: [
    {
      id: "c.md#状態遷移",
      heading: "状態遷移",
      at: 30,
      diagram: {
        states: ["a", "z", "closed"],
        start: "root_start",
        end: "root_end",
        transitions,
        notes: [{ state: "z", text: "注\nの続き" }],
      },
      meanings: [
        { state: "a", name: "受付済み", description: "受け付けた後", details: ["細目"] },
        { state: "z", name: "終了中", description: "消える", details: [] },
        { state: "closed", name: "終了", description: "消える", details: [] },
      ],
      lists: [
        { title: "接続の状態", items: ["受付済み (`a`): 受け付けた後", "終了中 (`z`) → 終了 (`closed`): 消える"] },
        { title: "セッションの状態", items: ["認証中 (`authenticating`): 認証だけ", "終了中 (`closing`)"] },
        { title: "出来事", items: ["メッセージ", "判断", "kill"] },
      ],
    },
  ],
  unreadStates: [{ id: "c.md#壊れた図", reason: "Parse error" }],
};

describe("generatedStateTexts", () => {
  it("writes out, for each state diagram, its heading as its title and an empty layout to be written by hand", () => {
    // WHEN
    const result = generatedStateTexts([group]);

    // THEN
    expect(result).toEqual({ "c.md#状態遷移": { title: "状態遷移", path: [], sink: "" } });
  });
});

describe("stateTextErrors", () => {
  it("lists a diagram without texts, texts of a diagram the specification does not have, and texts of a diagram the site cannot draw", () => {
    // GIVEN: input(Record<string, StateTexts>)
    const texts: Record<string, StateTexts> = {
      "c.md#壊れた図": { title: "", path: [], sink: "" },
      "c.md#消えた図": { title: "", path: [], sink: "" },
    };

    // WHEN
    const result = stateTextErrors([group], texts, "connection");

    // THEN
    expect(result).toEqual([
      "connection states: c.md#消えた図 is not in the specification",
      "connection states: c.md#壊れた図 cannot be drawn (Parse error)",
      "connection states: no texts for c.md#状態遷移",
    ]);
  });

  it("lists what cannot be laid out, a list of the section neither the diagram's nor named, a named list the section does not have, and an item out of the events", () => {
    // GIVEN: input(Record<string, StateTexts>)
    const texts: Record<string, StateTexts> = {
      "c.md#状態遷移": {
        title: "接続の状態",
        path: [],
        sink: "z",
        sideStates: "無い節",
        events: "出来事",
        eventsInBand: ["どこにもない"],
      },
    };

    // WHEN
    const result = stateTextErrors([group], texts, "connection");

    // THEN
    expect(result).toEqual(
      [
        "a is not placed",
        "the transition from root_start to a is not placed",
        "the transition from a to z is not placed",
        "the list セッションの状態 is not shown",
        "無い節 is not a list of the section",
        "no item of 出来事 starts with どこにもない",
      ].map((error) => `connection states c.md#状態遷移: ${error}`),
    );
  });

  it("lists an item of the other states' list that names no state, and a state the list of the diagram's states does not name", () => {
    // GIVEN: input(FlowGroup)
    const [diagram] = group.states;
    const loose: FlowGroup = {
      ...group,
      states: diagram
        ? [
            {
              ...diagram,
              meanings: diagram.meanings.filter((meaning) => meaning.state !== "z"),
              lists: diagram.lists.map((list) =>
                list.title === "セッションの状態" ? { ...list, items: [...list.items, "切断済み"] } : list,
              ),
            },
          ]
        : [],
    };

    // GIVEN: input(Record<string, StateTexts>)
    const texts: Record<string, StateTexts> = {
      "c.md#状態遷移": {
        title: "接続の状態",
        path: ["a"],
        sink: "z",
        sideStates: "セッションの状態",
        events: "出来事",
      },
    };

    // WHEN
    const result = stateTextErrors([loose], texts, "connection");

    // THEN
    expect(result).toEqual(
      ["z has no name in the list of its states", "the item 切断済み of セッションの状態 names no state"].map(
        (error) => `connection states c.md#状態遷移: ${error}`,
      ),
    );
  });

  it("accepts a list of the section that a state diagram of models/ draws, without the texts naming it", () => {
    // GIVEN: input(Record<string, StateTexts>)
    const texts: Record<string, StateTexts> = {
      "c.md#状態遷移": { title: "接続の状態", path: ["a"], sink: "z", events: "出来事" },
    };

    // WHEN
    const result = stateTextErrors([group], texts, "connection", new Set(["c.md#状態遷移\nセッションの状態"]));

    // THEN
    expect(result).toEqual([]);
  });

  it("accepts a diagram whose section has no list of its states, leaving its states without names", () => {
    // GIVEN: input(FlowGroup)
    const [diagram] = group.states;
    const bare: FlowGroup = {
      ...group,
      states: diagram ? [{ ...diagram, meanings: [], lists: [] }] : [],
      unreadStates: [],
    };

    // WHEN
    const result = stateTextErrors([bare], { "c.md#状態遷移": { title: "接続の状態", path: ["a"], sink: "z" } }, "c");

    // THEN
    expect(result).toEqual([]);
  });
});

describe("groupStates", () => {
  it("lays the diagram out as its texts say, with the names and meanings of its states, the other states the section lists, and the events not in the band", () => {
    // GIVEN: input(Record<string, StateTexts>)
    const texts: Record<string, StateTexts> = {
      "c.md#状態遷移": {
        title: "接続の状態",
        path: ["a"],
        sink: "z",
        sideStates: "セッションの状態",
        events: "出来事",
        eventsInBand: ["ki"],
      },
    };

    // GIVEN: output(PageStateDiagram[])
    const expected: PageStateDiagram[] = [
      {
        rows: [{ state: "a", into: transitions[0] as StateTransition, toSink: transitions[1] as StateTransition }],
        sink: "z",
        tail: [{ state: "closed", into: transitions[2] as StateTransition }],
        finish: transitions[3] as StateTransition,
        note: { text: "注の続き", from: 0 },
        id: "c.md#状態遷移",
        title: "接続の状態",
        at: 30,
        start: "root_start",
        end: "root_end",
        states: [
          { id: "a", name: "受付済み", meaning: ["受け付けた後", "細目"] },
          { id: "z", name: "終了中", meaning: ["消える"] },
          { id: "closed", name: "終了", meaning: ["消える"] },
        ],
        transitions,
        sideStates: {
          title: "セッションの状態",
          states: [
            { id: "authenticating", name: "認証中", meaning: ["認証だけ"] },
            { id: "closing", name: "終了中" },
          ],
        },
        events: { title: "出来事", items: ["メッセージ", "判断"] },
      },
    ];

    // WHEN
    const result = groupStates(group, texts);

    // THEN
    expect(result).toEqual(expected);
  });

  it("leaves out a diagram without texts", () => {
    // WHEN
    const result = groupStates(group, undefined);

    // THEN
    expect(result).toEqual([]);
  });
});

describe("namedState", () => {
  it("reads an item `名前 (`id`)` with its description after a colon, and nothing from an item that names no state", () => {
    // GIVEN: output(PageState[][])
    const expected: PageState[][] = [
      [{ id: "ready", name: "コマンド受付中" }],
      [{ id: "authenticating", name: "認証中", meaning: ["認証メッセージだけ"] }],
      [],
    ];

    // WHEN
    const result = ["コマンド受付中 (`ready`)", "認証中 (`authenticating`): 認証メッセージだけ", "メッセージ"].map(
      namedState,
    );

    // THEN
    expect(result).toEqual(expected);
  });
});

describe("groupStates of a model naming its states", () => {
  it("gives a state the model names its name without a meaning, so that it has no hint", () => {
    // GIVEN
    const named: FlowGroup = {
      ...group,
      states: [
        {
          id: "m/c.md",
          at: 5,
          diagram: {
            states: ["none"],
            start: "root_start",
            transitions: [{ id: "e0", from: "root_start", to: "none", label: "起動" }],
            notes: [],
          },
          meanings: [{ state: "none", name: "エントリなし", description: "", details: [] }],
          lists: [],
        },
      ],
    };

    // WHEN
    const result = groupStates(named, { "m/c.md": { title: "キャッシュ", path: ["none"] } });

    // THEN
    expect(result[0]?.states).toEqual([{ id: "none", name: "エントリなし" }]);
  });
});
