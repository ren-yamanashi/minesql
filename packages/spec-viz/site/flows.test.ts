import { describe, expect, it } from "vite-plus/test";
import type { TableTexts } from "../c4/texts.ts";
import type { TableGroup } from "../extract/module-tables.ts";
import type { FlowGroup } from "../extract/process-flows.ts";
import { generatedFlowTitles, type MainFlow, noteTexts, type PageFlowGroup, pageFlows, takeMainFlow } from "./flows.ts";
import type { PageSequence } from "./sequences.ts";
import { pageLayouts } from "./layouts.ts";

const groups: FlowGroup[] = [
  {
    part: "バッファプール",
    flows: [
      {
        id: "b.md#ページの要求",
        heading: "ページの要求",
        at: 3,
        source: "flowchart TD\n    A --> B",
        vertices: [
          { id: "A", label: "要求" },
          { id: "B", label: "返す" },
        ],
        arrows: [{ id: "L_A_B_0", from: "A", to: "B" }],
      },
    ],
    unread: [],
    sequences: [],
    unreadSequences: [],
    states: [],
    unreadStates: [],
  },
  {
    part: "境界",
    flows: [],
    unread: [{ id: "s.md#起動", reason: "Parse error" }],
    sequences: [],
    unreadSequences: [],
    states: [],
    unreadStates: [],
  },
  {
    part: "ロック",
    flows: [
      { id: "l.md#処理の流れ", at: 9, source: "flowchart TD\n    C", vertices: [{ id: "C", label: "C" }], arrows: [] },
    ],
    unread: [],
    sequences: [],
    unreadSequences: [],
    states: [],
    unreadStates: [],
  },
];

describe("generatedFlowTitles", () => {
  it("writes out, for each diagram, its subheading as its title, and an empty title for a diagram above the subheadings", () => {
    // WHEN
    const result = generatedFlowTitles(groups);

    // THEN
    expect(result).toEqual({ "b.md#ページの要求": "ページの要求", "l.md#処理の流れ": "" });
  });
});

describe("pageFlows", () => {
  it("gives the diagrams the titles of the texts, leaving out groups without a diagram that can be drawn", () => {
    // GIVEN: input(Record<string, string>)
    const titles: Record<string, string> = { "b.md#ページの要求": "ページを要求する", "l.md#処理の流れ": "" };

    // GIVEN: output(PageFlowGroup[])
    const expected: PageFlowGroup[] = [
      {
        part: "バッファプール",
        flows: [
          {
            id: "b.md#ページの要求",
            title: "ページを要求する",
            at: 3,
            source: "flowchart TD\n    A --> B",
            vertices: [
              { id: "A", label: "要求" },
              { id: "B", label: "返す" },
            ],
            arrows: [{ id: "L_A_B_0", from: "A", to: "B" }],
          },
        ],
      },
      {
        part: "ロック",
        flows: [
          {
            id: "l.md#処理の流れ",
            title: "",
            at: 9,
            source: "flowchart TD\n    C",
            vertices: [{ id: "C", label: "C" }],
            arrows: [],
          },
        ],
      },
    ];

    // WHEN
    const result = pageFlows(groups, titles, "storage");

    // THEN
    expect(result).toEqual(expected);
  });

  it("does not reject a title in the texts for an unread diagram, and does not return the diagram", () => {
    // GIVEN: input(Record<string, string>)
    const titles: Record<string, string> = {
      "b.md#ページの要求": "ページの要求",
      "s.md#起動": "起動",
      "l.md#処理の流れ": "",
    };

    // WHEN
    const result = pageFlows(groups, titles, "storage");

    // THEN
    expect(result.flatMap((group) => group.flows.map((flow) => flow.id))).toEqual([
      "b.md#ページの要求",
      "l.md#処理の流れ",
    ]);
  });

  it("rejects listing all texts without a title for a diagram of the specification and all texts with a title for a diagram not in it", () => {
    // GIVEN: input(Record<string, string>)
    const titles: Record<string, string> = { "b.md#ページの要求": "ページの要求", "b.md#消えた節": "消えた節" };

    // WHEN
    // THEN
    expect(() => pageFlows(groups, titles, "storage")).toThrow(
      [
        "the texts do not match the specification:",
        "storage flows: no title for l.md#処理の流れ",
        "storage flows: b.md#消えた節 is not in the specification",
      ].join("\n"),
    );
  });

  it("rejects texts without flows as missing a title for each diagram of the specification", () => {
    // WHEN
    // THEN
    expect(() => pageFlows(groups, undefined, "storage")).toThrow("storage flows: no title for b.md#ページの要求");
  });

  it("returns groups with only sequence diagrams too, giving the sequence diagrams the titles of the texts", () => {
    // GIVEN: input(FlowGroup[])
    const withSequence: FlowGroup[] = [
      ...groups,
      {
        part: "トランザクション",
        flows: [],
        unread: [],
        sequences: [
          { id: "t.md#コミット", heading: "コミット", at: 4, diagram: { participants: [], boxes: [], nodes: [] } },
        ],
        unreadSequences: [],
        states: [],
        unreadStates: [],
      },
    ];

    // GIVEN: input(Record<string, string>)
    const titles: Record<string, string> = { "b.md#ページの要求": "ページの要求", "l.md#処理の流れ": "" };

    // GIVEN: input(Record<string, string>)
    const sequenceTitles: Record<string, string> = { "t.md#コミット": "コミットの手順" };

    // WHEN
    const result = pageFlows(withSequence, titles, "storage", sequenceTitles);

    // THEN
    expect(result.map((group) => [group.part, group.sequences?.map((sequence) => sequence.title)])).toEqual([
      ["バッファプール", undefined],
      ["ロック", undefined],
      ["トランザクション", ["コミットの手順"]],
    ]);
  });

  it("rejects titles of sequence diagrams that disagree with the texts, together with the disagreements of the flowcharts", () => {
    // GIVEN: input(FlowGroup[])
    const withSequence: FlowGroup[] = [
      {
        flows: [],
        unread: [],
        sequences: [{ id: "t.md#コミット", at: 4, diagram: { participants: [], boxes: [], nodes: [] } }],
        unreadSequences: [],
        states: [],
        unreadStates: [],
      },
    ];

    // GIVEN: input(Record<string, string>)
    const titles: Record<string, string> = { "x.md#消えた図": "" };

    // WHEN
    // THEN
    expect(() => pageFlows(withSequence, titles, "storage", {})).toThrow(
      [
        "the texts do not match the specification:",
        "storage flows: x.md#消えた図 is not in the specification",
        "storage sequences: no title for t.md#コミット",
      ].join("\n"),
    );
  });

  it("returns groups with only state diagrams too, and rejects a state diagram without texts together with the other disagreements", () => {
    // GIVEN: input(FlowGroup[])
    const withState: FlowGroup[] = [
      {
        flows: [],
        unread: [],
        sequences: [],
        unreadSequences: [],
        states: [
          {
            id: "c.md#状態",
            at: 4,
            diagram: {
              states: ["a", "z"],
              start: "root_start",
              transitions: [
                { id: "edge0", from: "root_start", to: "a", label: "受け付け" },
                { id: "edge1", from: "a", to: "z", label: "閉じる" },
              ],
              notes: [],
            },
            meanings: [],
            lists: [],
          },
        ],
        unreadStates: [],
      },
    ];

    // WHEN
    const result = pageFlows(withState, {}, "connection", {}, [], {
      "c.md#状態": { title: "接続の状態", path: ["a"], sink: "z" },
    });

    // THEN
    expect(result.map((group) => group.states?.map((state) => state.title))).toEqual([["接続の状態"]]);
    expect(() => pageFlows(withState, { "x.md#消えた図": "" }, "connection", {}, [], {})).toThrow(
      [
        "the texts do not match the specification:",
        "connection flows: x.md#消えた図 is not in the specification",
        "connection states: no texts for c.md#状態",
      ].join("\n"),
    );
  });

  it("an envelope opens the table whose title read from the specification matches, even when the texts rename the table", () => {
    // GIVEN: input(FlowGroup[])
    const withSequence: FlowGroup[] = [
      {
        flows: [],
        unread: [],
        sequences: [
          {
            id: "t.md#コミット",
            at: 4,
            diagram: {
              participants: [],
              boxes: [],
              nodes: [
                { kind: "message", from: "T", to: "R", text: "書き出す (ログブロック)", reply: false },
                { kind: "message", from: "T", to: "R", text: "書き出す (ログの塊)", reply: false },
              ],
            },
          },
        ],
        unreadSequences: [],
        states: [],
        unreadStates: [],
      },
    ];

    // GIVEN: input(TableGroup[])
    const tableGroups: TableGroup[] = [{ tables: [{ id: "r.md#1", title: "ログブロック", fields: [] }], unread: [] }];

    // GIVEN: input(Record<string, TableTexts>)
    const tableTexts: Record<string, TableTexts> = { "r.md#1": { title: "ログの塊", fields: {} } };

    // WHEN
    const layouts = pageLayouts(tableGroups, tableTexts, "storage");
    const result = pageFlows(withSequence, {}, "storage", { "t.md#コミット": "" }, tableGroups);

    // THEN
    expect(layouts[0]?.tables[0]?.title).toBe("ログの塊");
    expect(result[0]?.sequences?.[0]?.nodes.map((node) => (node.kind === "message" ? node.opens : undefined))).toEqual([
      "r.md#1",
      undefined,
    ]);
  });

  describe("opens", () => {
    const withSequence: FlowGroup[] = [
      {
        flows: [],
        unread: [],
        sequences: [
          {
            id: "a.md#認証",
            at: 4,
            diagram: {
              participants: [],
              boxes: [],
              nodes: [
                { kind: "message", from: "C", to: "S", text: "続ける (名前 \\0 値)", reply: false },
                { kind: "message", from: "S", to: "C", text: "OK", reply: true },
              ],
            },
          },
        ],
        unreadSequences: [],
        states: [],
        unreadStates: [],
      },
    ];

    it("lets a message open the table the texts name for it", () => {
      // WHEN
      const result = pageFlows(withSequence, {}, "conn", { "a.md#認証": "" }, [], undefined, new Set(), {
        "a.md#認証": { "続ける (名前 \\0 値)": "conn/credentials.md" },
      });

      // THEN
      expect(
        result[0]?.sequences?.[0]?.nodes.map((node) => (node.kind === "message" ? node.opens : undefined)),
      ).toEqual(["conn/credentials.md", undefined]);
    });

    it("rejects a diagram that is not a sequence diagram of the page and a message its diagram does not have", () => {
      // WHEN
      const run = () =>
        pageFlows(withSequence, {}, "conn", { "a.md#認証": "" }, [], undefined, new Set(), {
          "a.md#認証": { 止める: "conn/stop.md" },
          "b.md#流れ": { 続ける: "conn/credentials.md" },
        });

      // THEN
      expect(run).toThrow(
        [
          "the texts do not match the specification:",
          "conn opens: b.md#流れ is not a sequence diagram of the page",
          "conn opens a.md#認証: no message is 止める",
        ].join("\n"),
      );
    });
  });
});

describe("takeMainFlow", () => {
  const flow = (id: string, at: number): PageFlowGroup["flows"][number] => ({
    id,
    title: "",
    at,
    source: "flowchart TD\n    A",
    vertices: [{ id: "A", label: "A" }],
    arrows: [],
  });
  const sequence = (id: string, at: number): PageSequence => ({
    id,
    title: id,
    at,
    participants: [],
    boxes: [],
    nodes: [],
  });
  const page: PageFlowGroup[] = [
    { flows: [flow("c.md#処理の流れ", 5)], sequences: [sequence("c.md#スレッドモデル", 2)] },
    { part: "認証", flows: [], sequences: [sequence("a.md#処理の流れ", 8)] },
  ];
  const texts = { heading: "主な流れ", restHeading: "細部" };

  it("takes out the flowchart of the main flow with its headings, and returns the other diagrams in their groups", () => {
    // GIVEN: output(MainFlow)
    const expected: MainFlow = { ...texts, group: { flows: [flow("c.md#処理の流れ", 5)] } };

    // WHEN
    const result = takeMainFlow(page, { id: "c.md#処理の流れ", ...texts }, "connection");

    // THEN
    expect(result.main).toEqual(expected);
    expect(result.rest).toEqual([
      { flows: [], sequences: [sequence("c.md#スレッドモデル", 2)] },
      { part: "認証", flows: [], sequences: [sequence("a.md#処理の流れ", 8)] },
    ]);
  });

  it("takes out the diagrams of a list of main flows in the order of the list, each with its notes", () => {
    // GIVEN: input(PageFlowGroup[])
    const notes = { "c.md#処理の流れ": [{ text: "補足", children: [] }] };
    const withNotes: PageFlowGroup[] = [
      { flows: [flow("c.md#処理の流れ", 5)], sequences: [sequence("c.md#スレッドモデル", 2)], notes },
      { part: "認証", flows: [], sequences: [sequence("a.md#処理の流れ", 8)] },
    ];

    // WHEN
    const result = takeMainFlow(withNotes, { id: ["a.md#処理の流れ", "c.md#処理の流れ"], ...texts }, "connection");

    // THEN
    expect(result.main.group).toEqual({
      flows: [{ ...flow("c.md#処理の流れ", 5), at: 1 }],
      sequences: [{ ...sequence("a.md#処理の流れ", 8), at: 0 }],
      notes,
    });
    expect(result.rest).toEqual([{ flows: [], sequences: [sequence("c.md#スレッドモデル", 2)], notes }]);
  });

  it("throws listing an id of a list of main flows named twice and one of no diagram", () => {
    // WHEN
    const run = () =>
      takeMainFlow(page, { id: ["c.md#処理の流れ", "c.md#処理の流れ", "x.md#無い"], ...texts }, "connection");

    // THEN
    expect(run).toThrow(
      [
        "the texts do not match the specification:",
        "connection mainFlow: c.md#処理の流れ is named twice",
        "connection mainFlow: no diagram of the page is x.md#無い",
      ].join("\n"),
    );
  });

  it("takes out the sequence diagram of the main flow, and leaves out the groups left without a diagram", () => {
    // WHEN
    const result = takeMainFlow(page, { id: "a.md#処理の流れ", ...texts }, "connection");

    // THEN
    expect(result.main.group).toEqual({ flows: [], sequences: [sequence("a.md#処理の流れ", 8)] });
    expect(result.rest).toEqual([page[0]]);
  });

  it("keeps the state diagrams in the other diagrams, and a group with only state diagrams", () => {
    // GIVEN: input(PageFlowGroup[])
    const state: NonNullable<PageFlowGroup["states"]>[number] = {
      id: "c.md#状態",
      title: "接続の状態",
      at: 7,
      states: [{ id: "a" }],
      start: "root_start",
      transitions: [],
      rows: [],
      sink: "a",
      tail: [],
    };
    const withState: PageFlowGroup[] = [{ flows: [flow("c.md#処理の流れ", 5)], states: [state] }];

    // WHEN
    const result = takeMainFlow(withState, { id: "c.md#処理の流れ", ...texts }, "connection");

    // THEN
    expect(result.rest).toEqual([{ flows: [], states: [state] }]);
  });

  it("moves the notes of the main flow into its group, and keeps a group with only tables to pick a row of", () => {
    // GIVEN: input(PageFlowGroup[])
    const choice: NonNullable<PageFlowGroup["choices"]>[number] = {
      id: "c.md#切り替え",
      title: "",
      at: 7,
      header: [],
      inputs: [],
      rows: [],
    };
    const withNotes: PageFlowGroup[] = [
      { flows: [flow("c.md#処理の流れ", 5)], notes: { "c.md#処理の流れ": [{ text: "補足", children: [] }] } },
      { part: "TLS", flows: [], choices: [choice] },
    ];

    // WHEN
    const result = takeMainFlow(withNotes, { id: "c.md#処理の流れ", ...texts }, "connection");

    // THEN
    expect(result.main.group).toEqual({
      flows: [flow("c.md#処理の流れ", 5)],
      notes: { "c.md#処理の流れ": [{ text: "補足", children: [] }] },
    });
    expect(result.rest).toEqual([{ part: "TLS", flows: [], choices: [choice] }]);
  });

  it("passes the joins and the notes of the other diagrams of a group left with no diagram to the groups kept", () => {
    // GIVEN: input(PageFlowGroup[])
    const join = { id: "j", from: "c.md#処理の流れ", to: "b.md#部品", title: "" } as never;
    const note = (text: string) => ({ text, children: [] });
    const withJoins: PageFlowGroup[] = [
      { part: "部品", flows: [flow("a.md#部品", 3)] },
      {
        flows: [flow("c.md#処理の流れ", 5)],
        notes: { "c.md#処理の流れ": [note("主")], "b.md#部品": [note("認証")], "x.md#無い": [note("無い")] },
        joins: [join],
      },
      { part: "認証", flows: [flow("b.md#部品", 8)] },
    ];

    // WHEN
    const result = takeMainFlow(withJoins, { id: "c.md#処理の流れ", ...texts }, "connection");

    // THEN
    expect(result.main.group).toEqual({
      flows: [flow("c.md#処理の流れ", 5)],
      notes: { "c.md#処理の流れ": [note("主")] },
    });
    expect(result.rest).toEqual([
      { part: "部品", flows: [flow("a.md#部品", 3)], notes: { "x.md#無い": [note("無い")] }, joins: [join] },
      { part: "認証", flows: [flow("b.md#部品", 8)], notes: { "b.md#部品": [note("認証")] } },
    ]);
  });

  it("keeps the trees in the other diagrams", () => {
    // GIVEN: input(PageFlowGroup[])
    const tree: NonNullable<PageFlowGroup["trees"]>[number] = { id: "m/t.md", title: "式の解決", at: 3, roots: [] };
    const withTree: PageFlowGroup[] = [{ flows: [flow("c.md#処理の流れ", 5)], trees: [tree] }];

    // WHEN
    const result = takeMainFlow(withTree, { id: "c.md#処理の流れ", ...texts }, "connection");

    // THEN
    expect(result.rest).toEqual([{ flows: [], trees: [tree] }]);
  });

  it("keeps a group with only scenarios in the other diagrams", () => {
    // GIVEN: input(PageFlowGroup[])
    const scenarios: NonNullable<PageFlowGroup["scenarios"]> = [
      { id: "c/s.md", title: "入れ子", at: 7, set: { draw: "stack", words: {} as never, scenarios: [] } },
    ];
    const withScenarios: PageFlowGroup[] = [{ flows: [flow("c.md#処理の流れ", 5)], scenarios }];

    // WHEN
    const result = takeMainFlow(withScenarios, { id: "c.md#処理の流れ", ...texts }, "connection");

    // THEN
    expect(result.rest).toEqual([{ flows: [], scenarios }]);
  });

  it("keeps a group with only timelines in the other diagrams", () => {
    // GIVEN: input(PageFlowGroup[])
    const timelines: NonNullable<PageFlowGroup["timelines"]> = [
      { id: "p/t.md", title: "対応付け", at: 7, from: ["p.md#対応付け"], participants: ["C", "S"], flows: [] },
    ];
    const withTimelines: PageFlowGroup[] = [
      { flows: [flow("c.md#処理の流れ", 5)] },
      { part: "部品", flows: [], timelines },
    ];

    // WHEN
    const result = takeMainFlow(withTimelines, { id: "c.md#処理の流れ", ...texts }, "connection");

    // THEN
    expect(result.rest).toEqual([{ part: "部品", flows: [], timelines }]);
  });

  it("keeps a group with only tables and sections shown as written in the other diagrams", () => {
    // GIVEN: input(PageFlowGroup[])
    const specTables: NonNullable<PageFlowGroup["specTables"]> = [{ id: "p.md#1", title: "", at: 7, tables: [] }];
    const prose: NonNullable<PageFlowGroup["prose"]> = [{ id: "p.md#説明", title: "説明", at: 9, nodes: [] }];
    const withWritten: PageFlowGroup[] = [
      { flows: [flow("c.md#処理の流れ", 5)] },
      { part: "部品", flows: [], specTables, prose },
    ];

    // WHEN
    const result = takeMainFlow(withWritten, { id: "c.md#処理の流れ", ...texts }, "connection");

    // THEN
    expect(result.rest).toEqual([{ part: "部品", flows: [], specTables, prose }]);
  });

  it("throws when the page has no diagram of the ID, or two or more", () => {
    // GIVEN: input(PageFlowGroup[])
    const twice: PageFlowGroup[] = [...page, { flows: [flow("c.md#処理の流れ", 9)] }];

    // WHEN
    // THEN
    expect(() => takeMainFlow(page, { id: "c.md#接続", ...texts }, "connection")).toThrow(
      "connection mainFlow: no diagram of the page is c.md#接続",
    );
    expect(() => takeMainFlow(twice, { id: "c.md#処理の流れ", ...texts }, "connection")).toThrow(
      "connection mainFlow: more than one diagram of the page is c.md#処理の流れ",
    );
  });
});

describe("noteTexts", () => {
  it("lists the texts of the notes and of the notes nested in them in the order written", () => {
    // GIVEN
    const notes = [
      { text: "a", children: [{ text: "b", children: [{ text: "c", children: [] }] }] },
      { text: "d", children: [] },
    ];

    // WHEN
    const result = noteTexts(notes);

    // THEN
    expect(result).toEqual(["a", "b", "c", "d"]);
  });
});
