import { beforeAll, describe, expect, it } from "vite-plus/test";
import type { C4Relation } from "../c4/types.ts";
import type { RelationSpec } from "../extract/relation-spec.ts";
import type { ModuleEntry } from "../extract/types.ts";
import type { SitePage } from "./pages.ts";
import { relationFixture, relationTexts } from "./relation-fixture.test-helper.ts";
import type { RelationTexts } from "./relation-texts.ts";
import { colorRelations, relationColor, relationEntry, relationPage, withRelationPages } from "./relations.ts";

const entry: ModuleEntry = { name: "プロトコル", description: "規約を定める", dir: "001_protocol" };

const overviewRelations: C4Relation[] = [
  { id: "client <-> server.conn", source: "client", target: "server.conn", tag: "overview", bidirectional: true },
];

let spec: RelationSpec;
beforeAll(async () => {
  spec = await relationFixture();
});

const texts = relationTexts;
const reference = "001_protocol/reference/spec.md#エラー";

describe("relationPage", () => {
  it("モジュールの表の行の名前を題名にし、ページの部分と、節を出さない文書の classDiagram を YAML の題名で並べる", () => {
    // WHEN
    const result = relationPage("protocol", entry, overviewRelations, texts, spec);

    // THEN
    expect(result.path).toBe("/protocol");
    expect(result.title).toBe("プロトコル");
    expect(result.color).toBe(relationColor.hex);
    expect(result.relation?.ends).toEqual(["client", "server.conn"]);
    expect(result.relation?.parts.purpose).toBe("言葉");
    expect(result.relation?.classes.diagrams).toEqual([
      { id: reference, title: "エラー", source: "classDiagram\n    class Error" },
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
      { texts: { ...texts, sequences: { "001_protocol/flow.md#全体像": "全体像" } } },
      "relations/protocol sequences: no title for 001_protocol/flow.md#SQL",
    ],
    [
      "仕様書にない classDiagram の題名がある",
      { texts: withClassTitles({ [reference]: "", "001_protocol/reference/spec.md#Ok": "" }) },
      "relations/protocol classes: 001_protocol/reference/spec.md#Ok is not in the specification",
    ],
    [
      "classDiagram の題名がない",
      { texts: withClassTitles({}) },
      `relations/protocol classes: no title for ${reference}`,
    ],
    [
      "節の中に描く classDiagram と題名で描く classDiagram の数の和が、仕様書の classDiagram の数と違う",
      { spec: () => ({ ...spec, classCount: 3 }) },
      "relations/protocol classes: 2 of the 3 classDiagrams of the specification are drawn",
    ],
    [
      "ページの部分が仕様書とずれる",
      { texts: { ...texts, unshown: {} } },
      "relations/protocol: the page does not show 001_protocol/README.md#仕様",
    ],
  ])("%s とき、ビルドを失敗させる", (_, change, message) => {
    // GIVEN: input
    const { spec: changedSpec, ...rest } = { spec: () => spec, ...change };
    const input = { entry, texts, spec: changedSpec(), ...rest };

    // WHEN
    const result = () => relationPage("protocol", input.entry, overviewRelations, input.texts, input.spec);

    // THEN
    expect(result).toThrow(message);
  });

  it("mermaid が読めない classDiagram があるとき、理由を添えてビルドを失敗させる", () => {
    // GIVEN: input(RelationSpec)
    const input: RelationSpec = {
      ...spec,
      unreadClasses: [{ id: "001_protocol/reference/spec.md#Error", reason: "Parse error" }],
      classCount: 3,
    };

    // WHEN
    const result = () =>
      relationPage(
        "protocol",
        entry,
        overviewRelations,
        withClassTitles({ [reference]: "", "001_protocol/reference/spec.md#Error": "" }),
        input,
      );

    // THEN
    expect(result).toThrow(
      new Error(
        [
          "the texts do not match the specification:",
          "relations/protocol classes: 2 of the 3 classDiagrams of the specification are drawn",
          "relations/protocol classes: 001_protocol/reference/spec.md#Error is not drawn (Parse error)",
        ].join("\n"),
      ),
    );
  });
});

function withClassTitles(titles: Record<string, string>): RelationTexts {
  return { ...texts, details: { ...texts.details, classes: { ...texts.details.classes, titles } } };
}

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
  it("ページを持つ全体像の関連と、ほかの図で同じ両端を結ぶ関連に色を付ける", () => {
    // GIVEN: input(C4Relation[])
    const relations: C4Relation[] = [
      ...overviewRelations,
      { id: "server.conn <-> server.dispatcher", source: "server.conn", target: "server.dispatcher", tag: "overview" },
      { id: "client <-> server.conn", source: "client", target: "server.conn", tag: "connection" },
    ];

    // WHEN
    const result = colorRelations(relations, ["client <-> server.conn"]);

    // THEN
    expect(result.map((relation) => relation.color)).toEqual([relationColor.name, undefined, relationColor.name]);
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
