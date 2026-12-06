import { describe, expect, it } from "vite-plus/test";
import type { Flowchart, FlowVertex, ModuleSpec, Part } from "../extract/types.ts";
import { ElementRegistry } from "./elements.ts";
import { buildModuleView, type ModuleContext } from "./module-view.ts";
import { buildOverview } from "./overview.ts";

const module = (name: string, slug: string, overviewId: string): ModuleSpec => ({
  entry: { name, description: `${name}の役割`, dir: `0_${slug}` },
  slug,
  overviewId,
  sources: [],
  parts: [],
});
const box = (id: string, label: string): FlowVertex => ({ id, label, shape: "box" });
const modules = [
  module("コネクションハンドラー", "connection", "conn"),
  module("内部セッション", "session", "session"),
  module("SQL パーサー", "parser", "parser"),
  module("データディクショナリ", "dictionary", "dict"),
];

/** A context with the overview's elements: server > conn, session > parser, dict. */
function context(): ModuleContext {
  const registry = new ElementRegistry();
  const overview: Flowchart = {
    direction: "TB",
    vertices: [
      box("conn", "コネクションハンドラー"),
      box("parser", "SQL パーサー"),
      box("dict", "データディクショナリ"),
    ],
    edges: [],
    subgraphs: [
      { id: "session", label: "内部セッション", members: ["parser"] },
      { id: "server", label: "サーバー", members: ["conn", "session", "dict"] },
    ],
  };
  const { moduleFqns } = buildOverview(overview, modules, registry);
  return { modules, moduleFqns, registry };
}

const withParts = (base: ModuleSpec, parts: Part[], flowchart?: Flowchart): ModuleSpec => ({
  ...base,
  parts,
  ...(flowchart ? { flowchart } : {}),
});
const fqns = (view: { include: { fqn: string }[] }) => view.include.map((entry) => entry.fqn);

describe("buildModuleView", () => {
  it("nests the listed parts as the subgraphs draw them, and refers to other modules by their elements", () => {
    const connection = withParts(
      modules[0]!,
      [
        { name: "サーバー", description: "受け入れる" },
        { name: "セッション", description: "認証する" },
      ],
      {
        direction: "TB",
        vertices: [box("N", "セッション"), box("I", "内部セッション")],
        edges: [{ from: "N", to: "I", label: "開く" }],
        subgraphs: [{ id: "S", label: "サーバー", members: ["N"] }],
      },
    );
    const { view, relations } = buildModuleView(connection, context());
    expect(view.of).toBe("server.conn");
    expect(view.include).toEqual([
      { fqn: "server.conn" },
      { fqn: "server.conn.s", description: "受け入れる" },
      { fqn: "server.conn.s.n", title: "セッション", description: "認証する" },
      { fqn: "server.session" },
    ]);
    expect(relations).toEqual([
      { source: "server.conn.s.n", target: "server.session", title: "開く", tag: "v_connection" },
    ]);
  });

  it("makes an unlisted subgraph a grouping and an unlisted vertex an external element", () => {
    const ctx = context();
    const dispatcherLike = withParts(
      modules[0]!,
      [{ name: "ディスパッチャ (Dispatcher)", description: "振り分ける" }],
      {
        direction: "TD" as "TB",
        vertices: [box("D", "ディスパッチャ"), box("C", "接続")],
        edges: [{ from: "D", to: "C" }],
        subgraphs: [{ id: "S", label: "セッション", members: ["D"] }],
      },
    );
    const { view } = buildModuleView(dispatcherLike, ctx);
    expect(ctx.registry.get("server.conn.s")?.kind).toBe("grouping");
    expect(ctx.registry.get("server.conn.s.d")?.kind).toBe("component");
    expect(ctx.registry.get("ext_c")).toEqual({ fqn: "ext_c", kind: "external", title: "接続" });
    expect(fqns(view)).toEqual(["server.conn", "server.conn.s", "server.conn.s.d", "ext_c"]);
  });

  it("puts the parts drawn inside another module's subgraph into that module, and a part outside the module's own boundary is external", () => {
    const ctx = context();
    const prepareLike = withParts(
      modules[1]!,
      [
        { name: "名前解決コンテキスト", description: "探す" },
        { name: "型の規則", description: "決める" },
      ],
      {
        direction: "LR",
        vertices: [box("N", "名前解決コンテキスト"), box("T", "テーブル参照"), box("K", "型の規則")],
        edges: [{ from: "K", to: "T" }],
        subgraphs: [
          { id: "own", label: "内部セッション", members: ["N"] },
          { id: "ast", label: "SQL パーサー (AST)", members: ["T"] },
        ],
      },
    );
    const { view } = buildModuleView(prepareLike, ctx);
    expect(fqns(view)).toEqual([
      "server.session",
      "server.session.n",
      "server.session.parser",
      "server.session.parser.t",
      "ext_k",
    ]);
    expect(view.direction).toBe("LR");
  });

  it("puts a listed part that notes another module into that module", () => {
    const ctx = context();
    const sessionLike = withParts(
      modules[1]!,
      [
        {
          name: "ディクショナリクライアント",
          description: "定義を取得する (データディクショナリの構成要素で、1 つ持つ)",
        },
      ],
      { direction: "TB", vertices: [box("DC", "ディクショナリクライアント")], edges: [], subgraphs: [] },
    );
    const { view } = buildModuleView(sessionLike, ctx);
    expect(fqns(view)).toEqual(["server.session", "server.dict", "server.dict.dc"]);
    expect(ctx.registry.get("server.dict.dc")?.color).toBe("m_dictionary");
  });

  it("makes a vertex named after the module itself a part of it, so that its arrows to the parts are valid", () => {
    const ctx = context();
    const sessionLike = withParts(modules[1]!, [{ name: "実行コンテキスト", description: "持つ" }], {
      direction: "TB",
      vertices: [box("S", "内部セッション"), box("X", "実行コンテキスト"), box("P", "SQL パーサー")],
      edges: [
        { from: "S", to: "X", label: "読む" },
        { from: "S", to: "P", label: "文字列" },
      ],
      subgraphs: [],
    });
    const { view, relations } = buildModuleView(sessionLike, ctx);
    expect(view.include[1]).toEqual({
      fqn: "server.session.s",
      title: "内部セッション",
      description: "内部セッションの役割",
    });
    expect(relations.map((relation) => [relation.source, relation.target])).toEqual([
      ["server.session.s", "server.session.x"],
      ["server.session.s", "server.session.parser"],
    ]);
  });

  it("lists the parts in the module when the specification has no flowchart", () => {
    const ctx = context();
    const parser = withParts(modules[2]!, [
      { name: "字句解析器 (lexer)", description: "切り出す" },
      { name: "AST", description: "" },
    ]);
    const { view, relations } = buildModuleView(parser, ctx);
    expect(view.include).toEqual([
      { fqn: "server.session.parser" },
      { fqn: "server.session.parser.p1", title: "字句解析器 (lexer)", description: "切り出す" },
      { fqn: "server.session.parser.p2", title: "AST" },
    ]);
    expect(ctx.registry.get("server.session.parser.p2")?.description).toBeUndefined();
    expect(relations).toEqual([]);
  });
});
