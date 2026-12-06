import { describe, expect, it } from "vite-plus/test";
import type { Flowchart, ModuleSpec } from "../extract/types.ts";
import { ElementRegistry } from "./elements.ts";
import { buildOverview } from "./overview.ts";
import type { C4Element, C4Relation, C4View } from "./types.ts";

const module = (name: string, slug: string, overviewId: string): ModuleSpec => ({
  entry: { name, description: `${name}の役割`, dir: `0_${slug}` },
  slug,
  overviewId,
  sources: [],
  parts: [],
});

const overview: Flowchart = {
  direction: "TB",
  vertices: [
    { id: "client", label: "クライアント (MySQL Shell など)", shape: "box" },
    { id: "parser", label: "SQL パーサー", shape: "box" },
    { id: "exec", label: "SQL コマンドが DML か", shape: "diamond" },
    { id: "engine", label: "ストレージエンジン", shape: "cylinder" },
  ],
  edges: [
    { from: "client", to: "parser", label: "メッセージ" },
    { from: "parser", to: "exec", label: "SQL コマンド" },
    { from: "exec", to: "engine", label: "NO (DDL)" },
    { from: "session", to: "client", label: "結果" },
  ],
  subgraphs: [
    { id: "session", label: "内部セッション", members: ["parser", "exec"] },
    { id: "server", label: "サーバー", members: ["session", "engine"] },
  ],
};
const modules: ModuleSpec[] = [
  module("内部セッション", "session", "session"),
  module("SQL パーサー", "parser", "parser"),
  module("ストレージエンジン", "storage", "engine"),
];

describe("buildOverview", () => {
  it("モジュールをコンテナ、ほかの subgraph をシステム、その外の頂点を人にする", () => {
    const registry = new ElementRegistry();

    // GIVEN: output(C4Element[])
    const expected: C4Element[] = [
      { fqn: "server", kind: "system", title: "サーバー" },
      {
        fqn: "server.session",
        kind: "container",
        title: "内部セッション",
        description: "内部セッションの役割",
        color: "m_session",
      },
      {
        fqn: "server.session.parser",
        kind: "container",
        title: "SQL パーサー",
        description: "SQL パーサーの役割",
        color: "m_parser",
      },
      {
        fqn: "server.engine",
        kind: "container",
        title: "ストレージエンジン",
        description: "ストレージエンジンの役割",
        color: "m_storage",
        shape: "cylinder",
      },
      { fqn: "client", kind: "actor", title: "クライアント (MySQL Shell など)" },
    ];

    // WHEN
    buildOverview(overview, modules, registry);

    // THEN
    expect(registry.elements).toEqual(expected);
  });

  it("各モジュールをその要素に対応づける", () => {
    // GIVEN: output([string, string][])
    const expected: [string, string][] = [
      ["session", "server.session"],
      ["parser", "server.session.parser"],
      ["storage", "server.engine"],
    ];

    // WHEN
    const result = buildOverview(overview, modules, new ElementRegistry());

    // THEN
    expect([...result.moduleFqns]).toEqual(expected);
  });

  it("判定の矢印をまとめ、subgraph から出る矢印を subgraph の要素の関係にする", () => {
    // GIVEN: output(C4Relation[])
    const expected: C4Relation[] = [
      {
        id: "client -> server.session.parser",
        source: "client",
        target: "server.session.parser",
        title: "メッセージ",
        tag: "overview",
      },
      {
        id: "server.session.parser -> server.engine",
        source: "server.session.parser",
        target: "server.engine",
        title: "NO (DDL)",
        tag: "overview",
      },
      { id: "server.session -> client", source: "server.session", target: "client", title: "結果", tag: "overview" },
    ];

    // WHEN
    const result = buildOverview(overview, modules, new ElementRegistry());

    // THEN
    expect(result.relations).toEqual(expected);
  });

  it("すべての要素を、図の向きの index ビューに含める", () => {
    // GIVEN: output(C4View)
    const expected: C4View = {
      id: "index",
      title: "全体像",
      direction: "TB",
      tag: "overview",
      include: ["server", "server.session", "server.session.parser", "server.engine", "client"].map((fqn) => ({ fqn })),
    };

    // WHEN
    const result = buildOverview(overview, modules, new ElementRegistry());

    // THEN
    expect(result.view).toEqual(expected);
  });
});
