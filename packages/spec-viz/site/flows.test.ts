import { describe, expect, it } from "vite-plus/test";
import type { TableTexts } from "../c4/texts.ts";
import type { TableGroup } from "../extract/module-tables.ts";
import type { FlowGroup } from "../extract/process-flows.ts";
import { generatedFlowTitles, type MainFlow, type PageFlowGroup, pageFlows, takeMainFlow } from "./flows.ts";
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
  },
  { part: "境界", flows: [], unread: [{ id: "s.md#起動", reason: "Parse error" }], sequences: [], unreadSequences: [] },
  {
    part: "ロック",
    flows: [
      { id: "l.md#処理の流れ", at: 9, source: "flowchart TD\n    C", vertices: [{ id: "C", label: "C" }], arrows: [] },
    ],
    unread: [],
    sequences: [],
    unreadSequences: [],
  },
];

describe("generatedFlowTitles", () => {
  it("図ごとに、小見出しの名前を題名として書き出し、小見出しの上の図は空にする", () => {
    // WHEN
    const result = generatedFlowTitles(groups);

    // THEN
    expect(result).toEqual({ "b.md#ページの要求": "ページの要求", "l.md#処理の流れ": "" });
  });
});

describe("pageFlows", () => {
  it("図に文言の題名を当て、描ける図のない群を除く", () => {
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

  it("読めない図の題名が文言にあっても拒まず、その図を返さない", () => {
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

  it("仕様書の図の題名がない文言と、仕様書にない図の題名がある文言を、すべて挙げて拒む", () => {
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

  it("文言に flows がなければ、仕様書の図ごとに題名がないとして拒む", () => {
    // WHEN
    // THEN
    expect(() => pageFlows(groups, undefined, "storage")).toThrow("storage flows: no title for b.md#ページの要求");
  });

  it("シーケンス図だけの群も返し、シーケンス図に文言の題名を当てる", () => {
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

  it("シーケンス図の題名が文言と食い違えば、flowchart の食い違いと合わせて拒む", () => {
    // GIVEN: input(FlowGroup[])
    const withSequence: FlowGroup[] = [
      {
        flows: [],
        unread: [],
        sequences: [{ id: "t.md#コミット", at: 4, diagram: { participants: [], boxes: [], nodes: [] } }],
        unreadSequences: [],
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

  it("表の題名を文言で直しても、封筒は仕様書から読んだ題名と一致する表を開く", () => {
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

  it("主な流れの flowchart を見出しとともに取り出し、残りの図を元の群のまま返す", () => {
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

  it("主な流れのシーケンス図を取り出し、図の残らない群を除く", () => {
    // WHEN
    const result = takeMainFlow(page, { id: "a.md#処理の流れ", ...texts }, "connection");

    // THEN
    expect(result.main.group).toEqual({ flows: [], sequences: [sequence("a.md#処理の流れ", 8)] });
    expect(result.rest).toEqual([page[0]]);
  });

  it("その ID の図がページにないか、2 つ以上あれば例外を投げる", () => {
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
