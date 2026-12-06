import { describe, expect, it } from "vite-plus/test";
import type { FlowGroup } from "../extract/process-flows.ts";
import { generatedFlowTitles, type PageFlowGroup, pageFlows } from "./flows.ts";

const groups: FlowGroup[] = [
  {
    part: "バッファプール",
    flows: [
      {
        id: "b.md#ページの要求",
        heading: "ページの要求",
        source: "flowchart TD\n    A --> B",
        vertices: [
          { id: "A", label: "要求" },
          { id: "B", label: "返す" },
        ],
        arrows: [{ id: "L_A_B_0", from: "A", to: "B" }],
      },
    ],
    unread: [],
  },
  { part: "境界", flows: [], unread: [{ id: "s.md#起動", reason: "Parse error" }] },
  {
    part: "ロック",
    flows: [{ id: "l.md#処理の流れ", source: "flowchart TD\n    C", vertices: [{ id: "C", label: "C" }], arrows: [] }],
    unread: [],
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
});
