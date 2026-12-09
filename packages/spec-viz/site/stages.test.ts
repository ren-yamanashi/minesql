import { describe, expect, it } from "vite-plus/test";
import type { StageTexts } from "../c4/texts-yaml-parts.ts";
import type { ChildPage } from "./children.ts";
import type { PageFlow } from "./flows.ts";
import type { SitePage } from "./pages.ts";
import type { RelationContent } from "./relations.ts";
import type { PageSequence } from "./sequences.ts";
import { withStages } from "./stages.ts";

const note = (text: string) => ({ kind: "note" as const, over: ["C", "S"], text });
const sequence: PageSequence = {
  id: "p.md#全体像",
  title: "1 つの接続の流れ",
  at: 0,
  participants: [],
  boxes: [],
  nodes: [
    note("1. 接続確立 (サーバーが accept)"),
    { kind: "message", from: "S", to: "C", text: "ServerHello", reply: false },
    { kind: "block", block: "opt", branches: [{ label: "任意", nodes: [note("2. capability ネゴシエーション")] }] },
    note("3. 認証 (セッション確立)"),
    note("3. 認証の後"),
  ],
};
const flow: PageFlow = {
  id: "m/flow.md",
  title: "流れ",
  at: 10,
  source: "flowchart TD\n  A --> B",
  vertices: [
    { id: "A", label: "受け取る" },
    { id: "B", label: "返す" },
  ],
  arrows: [{ id: "L_A_B_0", from: "A", to: "B" }],
};
const relation = { ends: ["client", "server"], parts: { anchors: {}, inside: { heading: "中", flow: { sequence } } } };
const pages: SitePage[] = [
  { path: "/p", viewId: "p", title: "プロトコル", relation: relation as unknown as RelationContent },
  { path: "/m", viewId: "m", title: "モジュール", flows: [{ flows: [flow] }] },
];
const child = (id: string, stage: StageTexts): ChildPage => ({
  module: id.split("/")[0] ?? "",
  id,
  path: `/${id}`,
  parent: id.split("/")[0] ?? "",
  sections: [`x.md#${id}`],
  stage,
  title: `${id} の題`,
  reference: false,
});

describe("withStages", () => {
  it("makes the note a stage's words start and the box a stage names open their child pages, in a block and in the main flow of a relation", () => {
    // GIVEN
    const { stage: _stage, ...linked } = child("m/linked", { drawing: "m/flow.md", box: "A" });
    const children = [
      child("p/cap", { drawing: "p.md#全体像", note: "2. capability" }),
      child("m/b", { drawing: "m/flow.md", box: "B" }),
      { ...linked, after: "m/flow.md" },
    ];

    // WHEN
    const result = withStages(pages, children);

    // THEN
    const staged = result[0]?.relation?.parts.inside?.flow?.sequence?.nodes[2];
    expect(staged).toEqual({
      kind: "block",
      block: "opt",
      branches: [
        {
          label: "任意",
          nodes: [{ ...note("2. capability ネゴシエーション"), page: { path: "/p/cap", title: "p/cap の題" } }],
        },
      ],
    });
    expect(result[1]?.flows?.[0]?.flows[0]?.pages).toEqual({ B: { path: "/m/b", title: "m/b の題" } });
  });

  it("leaves the pages whose flows no stage opens a page from as they are", () => {
    // WHEN
    const result = withStages(pages, []);

    // THEN
    expect(result).toEqual(pages);
  });

  it("throws, listing every mismatch: a drawing the page above does not play, words no note or two notes start, a box the flowchart lacks, a stage of the other kind, and a stage another page takes", () => {
    // GIVEN
    const children = [
      child("p/none", { drawing: "p.md#無い", note: "1." }),
      child("p/missing", { drawing: "p.md#全体像", note: "9." }),
      child("p/two", { drawing: "p.md#全体像", note: "3. 認証" }),
      child("m/missing", { drawing: "m/flow.md", box: "Z" }),
      child("m/note", { drawing: "m/flow.md", note: "受け取る" }),
      child("p/box", { drawing: "p.md#全体像", box: "A" }),
      child("p/first", { drawing: "p.md#全体像", note: "1." }),
      child("p/again", { drawing: "p.md#全体像", note: "1. 接続確立" }),
    ];

    // WHEN
    const run = () => withStages(pages, children);

    // THEN
    expect(run).toThrow(
      [
        "the texts do not match the specification:",
        "p/none stage: p.md#無い is not a sequence diagram or a flowchart the page above plays",
        "p/missing stage: no note of p.md#全体像 starts with 9.",
        "p/two stage: more than one note of p.md#全体像 starts with 3. 認証",
        "p/box stage: p.md#全体像 is a sequence diagram, whose stages are notes",
        "p/again stage: 1. 接続確立 (サーバーが accept) of p.md#全体像 opens another page",
        "m/missing stage: Z is not a box of m/flow.md",
        "m/note stage: m/flow.md is a flowchart, whose stages are boxes",
      ].join("\n"),
    );
  });
});
