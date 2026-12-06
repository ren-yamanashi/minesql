import { describe, expect, it } from "vite-plus/test";
import type { C4Relation } from "../c4/types.ts";
import type { RelationSpec } from "../extract/relation-spec.ts";
import type { ModuleEntry } from "../extract/types.ts";
import type { SitePage } from "./pages.ts";
import type { RelationTexts } from "./relation-texts.ts";
import { colorRelations, relationColor, relationEntry, relationPage, withRelationPages } from "./relations.ts";

const entry: ModuleEntry = { name: "プロトコル", description: "規約を定める", dir: "001_protocol" };

const overviewRelations: C4Relation[] = [
  { id: "client <-> server.conn", source: "client", target: "server.conn", tag: "overview", bidirectional: true },
];

const diagram = {
  participants: [
    { id: "C", name: "クライアント" },
    { id: "S", name: "サーバー" },
  ],
  boxes: [],
  nodes: [{ kind: "message" as const, from: "C", to: "S", text: "接続", reply: false }],
};

const spec: RelationSpec = {
  sequences: [
    { id: "flow.md#SQL 実行の流れ", heading: "SQL 実行の流れ", at: 40, diagram },
    { id: "flow.md#全体像", heading: "全体像", at: 10, diagram },
  ],
  unreadSequences: [],
  classes: [{ id: "spec.md#Row", heading: "Row", source: "classDiagram\n    class Row" }],
  unreadClasses: [],
  classCount: 1,
};

const texts: RelationTexts = {
  relation: "client <-> server.conn",
  hint: "線の仕様",
  sequences: {
    heading: "メッセージの順",
    hint: "再生する",
    titles: { "flow.md#全体像": "接続から終了まで", "flow.md#SQL 実行の流れ": "SQL 実行の流れ" },
  },
  classes: { heading: "メッセージの構造", hint: "そのまま描く", titles: { "spec.md#Row": "SQL 実行" } },
};

describe("relationPage", () => {
  it("モジュールの表の行の名前を題名にし、YAML の見出しと題名で、シーケンス図を文書の順に、classDiagram を並べる", () => {
    // WHEN
    const result = relationPage("protocol", entry, overviewRelations, texts, spec);

    // THEN
    expect(result.path).toBe("/protocol");
    expect(result.title).toBe("プロトコル");
    expect(result.color).toBe(relationColor.hex);
    expect(result.relation?.ends).toEqual(["client", "server.conn"]);
    expect(result.relation?.sequences.heading).toBe("メッセージの順");
    expect(result.relation?.sequences.diagrams.map((sequence) => sequence.title)).toEqual([
      "接続から終了まで",
      "SQL 実行の流れ",
    ]);
    expect(result.relation?.classes.diagrams).toEqual([
      { id: "spec.md#Row", title: "SQL 実行", source: "classDiagram\n    class Row" },
    ]);
  });

  it.each([
    [
      "モジュールの表にディレクトリの行がない",
      { entry: undefined },
      "relations/protocol: no module of the specification has the directory of protocol",
    ],
    [
      "全体像にない関連を指す",
      { texts: { ...texts, relation: "client -> server.conn" } },
      "relations/protocol relation: client -> server.conn is not a relation of the overview",
    ],
    [
      "シーケンス図の題名がない",
      { texts: { ...texts, sequences: { ...texts.sequences, titles: { "flow.md#全体像": "全体像" } } } },
      "relations/protocol sequences: no title for flow.md#SQL 実行の流れ",
    ],
    [
      "仕様書にない classDiagram の題名がある",
      { texts: { ...texts, classes: { ...texts.classes, titles: { "spec.md#Row": "", "spec.md#Ok": "" } } } },
      "relations/protocol classes: spec.md#Ok is not in the specification",
    ],
    [
      "classDiagram の題名がない",
      { texts: { ...texts, classes: { ...texts.classes, titles: {} } } },
      "relations/protocol classes: no title for spec.md#Row",
    ],
    [
      "描く classDiagram の数が仕様書の classDiagram の数と違う",
      { spec: { ...spec, classCount: 2 } },
      "relations/protocol classes: 1 of the 2 classDiagrams of the specification are drawn",
    ],
  ])("%s とき、ビルドを失敗させる", (_, change, message) => {
    // GIVEN: input
    const input = { entry, texts, spec, ...change };

    // WHEN
    const result = () => relationPage("protocol", input.entry, overviewRelations, input.texts, input.spec);

    // THEN
    expect(result).toThrow(message);
  });

  it("mermaid が読めない classDiagram があるとき、理由を添えてビルドを失敗させる", () => {
    // GIVEN: input(RelationSpec)
    const input: RelationSpec = {
      ...spec,
      unreadClasses: [{ id: "spec.md#Error", reason: "Parse error" }],
      classCount: 2,
    };

    // WHEN
    const result = () =>
      relationPage(
        "protocol",
        entry,
        overviewRelations,
        { ...texts, classes: { ...texts.classes, titles: { "spec.md#Row": "", "spec.md#Error": "" } } },
        input,
      );

    // THEN
    expect(result).toThrow(
      new Error(
        [
          "the texts do not match the specification:",
          "relations/protocol classes: 1 of the 2 classDiagrams of the specification are drawn",
          "relations/protocol classes: spec.md#Error is not drawn (Parse error)",
        ].join("\n"),
      ),
    );
  });
});

describe("relationEntry", () => {
  it("ディレクトリから番号を除いた名前が slug の行を返す", () => {
    // GIVEN: input(ModuleEntry[])
    const entries: ModuleEntry[] = [{ name: "コネクションハンドラー", description: "", dir: "002_connection" }, entry];

    // WHEN
    const result = relationEntry("protocol", entries);

    // THEN
    expect(result).toEqual(entry);
  });

  it.each([
    ["slug を含むだけの別のディレクトリの行", { name: "拡張", description: "", dir: "002_protocol_ext" }],
    ["ディレクトリのない行", { name: "プロトコル", description: "", dir: undefined }],
  ])("%sしかないとき、undefined を返す", (_, row) => {
    // GIVEN: input(ModuleEntry[])
    const entries: ModuleEntry[] = [row];

    // WHEN
    const result = relationEntry("protocol", entries);

    // THEN
    expect(result).toBeUndefined();
  });
});

describe("colorRelations", () => {
  it("全体像の関連のうち、ページを持つ ID の関連だけに色を付ける", () => {
    // GIVEN: input(C4Relation[])
    const relations: C4Relation[] = [
      ...overviewRelations,
      { id: "server.conn <-> server.dispatcher", source: "server.conn", target: "server.dispatcher", tag: "overview" },
      { id: "client <-> server.conn", source: "client", target: "server.conn", tag: "connection" },
    ];

    // WHEN
    const result = colorRelations(relations, ["client <-> server.conn"]);

    // THEN
    expect(result.map((relation) => relation.color)).toEqual([relationColor.name, undefined, undefined]);
  });
});

describe("withRelationPages", () => {
  it("全体像の後に、モジュールと関連のページをモジュールの表の順に並べる", () => {
    // GIVEN: input(SitePage[])
    const pages: SitePage[] = [
      { path: "/", viewId: "index", title: "全体像" },
      { path: "/connection", viewId: "connection", title: "コネクションハンドラー" },
    ];
    const entries: ModuleEntry[] = [entry, { name: "コネクションハンドラー", description: "", dir: "002_connection" }];

    // WHEN
    const result = withRelationPages(pages, [{ path: "/protocol", viewId: "protocol", title: "プロトコル" }], entries);

    // THEN
    expect(result.map((page) => page.path)).toEqual(["/", "/protocol", "/connection"]);
  });
});
