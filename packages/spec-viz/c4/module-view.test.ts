import { describe, expect, it } from "vite-plus/test";
import type { Flowchart, FlowVertex, ModuleSpec, Part } from "../extract/types.ts";
import { ElementRegistry } from "./elements.ts";
import { buildModuleView, type ModuleContext } from "./module-view.ts";
import { buildOverview } from "./overview.ts";
import type { C4Relation, C4View, ViewInclude } from "./types.ts";

const module = (name: string, slug: string, overviewId: string): ModuleSpec => ({
  entry: { name, description: `${name}の役割`, dir: `0_${slug}` },
  slug,
  overviewId,
  sources: [],
  parts: [],
});
const box = (id: string, label: string): FlowVertex => ({ id, label, shape: "box" });
const [connection, session, parser, dictionary] = [
  module("コネクションハンドラー", "connection", "conn"),
  module("内部セッション", "session", "session"),
  module("SQL パーサー", "parser", "parser"),
  module("データディクショナリ", "dictionary", "dict"),
] as const;
const modules: ModuleSpec[] = [connection, session, parser, dictionary];

const context = (): ModuleContext => {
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
};

const withParts = (base: ModuleSpec, parts: Part[], flowchart?: Flowchart): ModuleSpec => ({
  ...base,
  parts,
  ...(flowchart ? { flowchart } : {}),
});
const fqns = (include: ViewInclude[]) => include.map((entry) => entry.fqn);

describe("buildModuleView", () => {
  it("nests the parts as the subgraphs do, and shows other modules by their elements", () => {
    // GIVEN: input(ModuleSpec)
    const input: ModuleSpec = withParts(
      connection,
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

    // GIVEN: output(ViewInclude[])
    const include: ViewInclude[] = [
      { fqn: "server.conn" },
      { fqn: "server.conn.s", description: "受け入れる" },
      { fqn: "server.conn.s.n", title: "セッション", description: "認証する" },
      { fqn: "server.session" },
    ];

    // GIVEN: output(C4Relation[])
    const relations: C4Relation[] = [
      {
        id: "server.conn.s.n -> server.session",
        source: "server.conn.s.n",
        target: "server.session",
        title: "開く",
        tag: "v_connection",
      },
    ];

    // WHEN
    const result = buildModuleView(input, context());

    // THEN
    expect(result.view.of).toBe("server.conn");
    expect(result.view.include).toEqual(include);
    expect(result.relations).toEqual(relations);
  });

  it("makes an unlisted subgraph a grouping and an unlisted vertex an external element", () => {
    const ctx = context();

    // GIVEN: input(ModuleSpec)
    const input: ModuleSpec = withParts(
      connection,
      [{ name: "ディスパッチャ (Dispatcher)", description: "振り分ける" }],
      {
        direction: "TB",
        vertices: [box("D", "ディスパッチャ"), box("C", "接続")],
        edges: [{ from: "D", to: "C" }],
        subgraphs: [{ id: "S", label: "セッション", members: ["D"] }],
      },
    );

    // WHEN
    const result = buildModuleView(input, ctx);

    // THEN
    expect(ctx.registry.get("server.conn.s")?.kind).toBe("grouping");
    expect(ctx.registry.get("server.conn.s.d")?.kind).toBe("component");
    expect(ctx.registry.get("ext_c")).toEqual({ fqn: "ext_c", kind: "external", title: "接続" });
    expect(fqns(result.view.include)).toEqual(["server.conn", "server.conn.s", "server.conn.s.d", "ext_c"]);
  });

  it("puts the parts in another module's subgraph into that module, and makes the parts outside its own boundary external elements", () => {
    // GIVEN: input(ModuleSpec)
    const input: ModuleSpec = withParts(
      session,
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

    // WHEN
    const result = buildModuleView(input, context());

    // THEN
    expect(fqns(result.view.include)).toEqual([
      "server.session",
      "server.session.n",
      "server.session.parser",
      "server.session.parser.t",
      "ext_k",
    ]);
    expect(result.view.direction).toBe("LR");
  });

  it("puts a part noted as a part of another module into that module", () => {
    const ctx = context();

    // GIVEN: input(ModuleSpec)
    const input: ModuleSpec = withParts(
      session,
      [
        {
          name: "ディクショナリクライアント",
          description: "定義を取得する (データディクショナリの構成要素で、1 つ持つ)",
        },
      ],
      { direction: "TB", vertices: [box("DC", "ディクショナリクライアント")], edges: [], subgraphs: [] },
    );

    // WHEN
    const result = buildModuleView(input, ctx);

    // THEN
    expect(fqns(result.view.include)).toEqual(["server.session", "server.dict", "server.dict.dc"]);
    expect(ctx.registry.get("server.dict.dc")?.color).toBe("m_dictionary");
  });

  it("makes the vertex named after the module its own part, and the arrows from it to the parts relations", () => {
    // GIVEN: input(ModuleSpec)
    const input: ModuleSpec = withParts(session, [{ name: "実行コンテキスト", description: "持つ" }], {
      direction: "TB",
      vertices: [box("S", "内部セッション"), box("X", "実行コンテキスト"), box("P", "SQL パーサー")],
      edges: [
        { from: "S", to: "X", label: "読む" },
        { from: "S", to: "P", label: "文字列" },
      ],
      subgraphs: [],
    });

    // GIVEN: output(ViewInclude)
    const own: ViewInclude = { fqn: "server.session.s", title: "内部セッション", description: "内部セッションの役割" };

    // WHEN
    const result = buildModuleView(input, context());

    // THEN
    expect(result.view.include[1]).toEqual(own);
    expect(result.relations.map((relation) => [relation.source, relation.target])).toEqual([
      ["server.session.s", "server.session.x"],
      ["server.session.s", "server.session.parser"],
    ]);
  });

  it("lines the parts up inside the module when the specification has no diagram", () => {
    const ctx = context();

    // GIVEN: input(ModuleSpec)
    const input: ModuleSpec = withParts(parser, [
      { name: "字句解析器 (lexer)", description: "切り出す" },
      { name: "AST", description: "" },
    ]);

    // GIVEN: output(ViewInclude[])
    const include: ViewInclude[] = [
      { fqn: "server.session.parser" },
      { fqn: "server.session.parser.p1", title: "字句解析器 (lexer)", description: "切り出す" },
      { fqn: "server.session.parser.p2", title: "AST" },
    ];

    // WHEN
    const result = buildModuleView(input, ctx);

    // THEN
    expect(result.view.include).toEqual(include);
    expect(ctx.registry.get("server.session.parser.p2")?.description).toBeUndefined();
    expect(result.relations).toEqual([]);
  });

  it("makes the second and later diagrams unscoped views drawn with the texts of the module's page, and the same part of both diagrams the same element", () => {
    const ctx = context();

    // GIVEN: input(ModuleSpec)
    const input: ModuleSpec = {
      ...withParts(
        connection,
        [
          { name: "セッション", description: "認証する" },
          { name: "受け付け", description: "受け付ける" },
        ],
        {
          direction: "TB",
          vertices: [box("S", "セッション"), box("A", "受け付け")],
          edges: [{ from: "A", to: "S", label: "渡す" }],
          subgraphs: [{ id: "own", label: "コネクションハンドラー", members: ["S", "A"] }],
        },
      ),
      moreFlowcharts: [
        {
          title: "起動",
          flowchart: {
            direction: "LR",
            vertices: [box("X", "受け付け"), box("Y", "セッション")],
            edges: [{ from: "X", to: "Y", label: "作る" }],
            subgraphs: [{ id: "own", label: "コネクションハンドラー", members: ["X", "Y"] }],
          },
        },
      ],
    };

    // GIVEN: output(C4View[])
    const moreViews: C4View[] = [
      {
        id: "connection_2",
        page: "connection",
        title: "起動",
        direction: "LR",
        tag: "v_connection_2",
        include: [
          { fqn: "server.conn" },
          { fqn: "server.conn.a", title: "受け付け", description: "受け付ける" },
          { fqn: "server.conn.s", title: "セッション", description: "認証する" },
        ],
      },
    ];

    // GIVEN: output([string, string, string | undefined][])
    const relations: [string, string, string | undefined][] = [
      ["server.conn.a -> server.conn.s", "v_connection", "渡す"],
      ["server.conn.a -> server.conn.s (2)", "v_connection_2", "作る"],
    ];

    // WHEN
    const result = buildModuleView(input, ctx);

    // THEN
    expect(result.view).toMatchObject({ id: "connection", of: "server.conn", tag: "v_connection" });
    expect(result.moreViews).toEqual(moreViews);
    expect(result.relations.map((relation) => [relation.id, relation.tag, relation.title])).toEqual(relations);
    expect(ctx.registry.elements.filter((element) => element.fqn.startsWith("server.conn."))).toHaveLength(2);
  });

  it("draws a further diagram with the parts of its own document, and a vertex named after a part the first diagram nests as that part with what it is inside", () => {
    const ctx = context();

    // GIVEN: input(ModuleSpec)
    const input: ModuleSpec = {
      ...withParts(
        connection,
        [
          { name: "接続", description: "読み書きする" },
          { name: "セッション", description: "認証する" },
        ],
        {
          direction: "TB",
          vertices: [box("N", "セッション")],
          edges: [],
          subgraphs: [{ id: "C", label: "接続", members: ["N"] }],
        },
      ),
      moreFlowcharts: [
        {
          title: "認証",
          flowchart: {
            direction: "TB",
            vertices: [
              box("S", "セッション"),
              box("A", "認証ハンドラ"),
              box("I", "内部セッション<br/>(実行ユーザーを持つ)"),
            ],
            edges: [
              { from: "S", to: "A", label: "作る" },
              { from: "S", to: "I", label: "切り替える" },
            ],
            subgraphs: [],
          },
          parts: [{ name: "認証ハンドラ", description: "やり取りを進める" }],
        },
      ],
    };

    // GIVEN: output(ViewInclude[])
    const include: ViewInclude[] = [
      { fqn: "server.conn" },
      { fqn: "server.conn.c" },
      { fqn: "server.conn.c.n", title: "セッション" },
      { fqn: "server.conn.a", title: "認証ハンドラ", description: "やり取りを進める" },
      { fqn: "server.session" },
    ];

    // WHEN
    const result = buildModuleView(input, ctx);

    // THEN
    expect(result.moreViews[0]?.include).toEqual(include);
    expect(result.relations.map((relation) => [relation.source, relation.target])).toEqual([
      ["server.conn.c.n", "server.conn.a"],
      ["server.conn.c.n", "server.session"],
    ]);
  });

  it("scopes a diagram of the inside of a part to the part, drawing the subgraph named after the part or the module as the part", () => {
    // GIVEN: input(ModuleSpec)
    const inside = (title: string, boundary: string): NonNullable<ModuleSpec["moreFlowcharts"]>[number] => ({
      title,
      flowchart: {
        direction: "LR",
        vertices: [box("X", "行")],
        edges: [],
        subgraphs: [{ id: "b", label: boundary, members: ["X"] }],
      },
      parts: [{ name: "行", description: "値を持つ" }],
      part: "ストア",
    });
    const input: ModuleSpec = {
      ...withParts(dictionary, [{ name: "ストア", description: "保存する" }], {
        direction: "TB",
        vertices: [box("S", "ストア")],
        edges: [],
        subgraphs: [],
      }),
      moreFlowcharts: [inside("ストアの中", "ストア"), inside("サーバーから見たストア", "データディクショナリ")],
    };

    // WHEN
    const result = buildModuleView(input, context());

    // THEN
    expect(result.moreViews.map((view) => [view.id, view.of, view.page, fqns(view.include)])).toEqual([
      ["dictionary_2", "server.dict.s", "dictionary", ["server.dict", "server.dict.s", "server.dict.s.x"]],
      ["dictionary_3", "server.dict.s", "dictionary", ["server.dict", "server.dict.s", "server.dict.s.x"]],
    ]);
  });

  it("throws when a diagram of the inside of a part names a part no diagram of the module draws", () => {
    // GIVEN: input(ModuleSpec)
    const input: ModuleSpec = {
      ...withParts(dictionary, [{ name: "ストア", description: "保存する" }], {
        direction: "TB",
        vertices: [box("S", "ストア")],
        edges: [],
        subgraphs: [],
      }),
      moreFlowcharts: [
        {
          title: "キャッシュ",
          flowchart: { direction: "LR", vertices: [], edges: [], subgraphs: [] },
          part: "キャッシュ",
        },
      ],
    };

    // WHEN
    const run = () => buildModuleView(input, context());

    // THEN
    expect(run).toThrow("dictionary: the part キャッシュ is in no diagram of the module before it");
  });

  it("draws apart a vertex named after a module holding another module the diagram draws, or after an element holding the module", () => {
    // GIVEN: input(ModuleSpec)
    const input: ModuleSpec = withParts(dictionary, [{ name: "ストア", description: "保存する" }], {
      direction: "LR",
      vertices: [
        box("S", "ストア"),
        box("P", "SQL パーサー"),
        box("I", "内部セッション"),
        box("V", "サーバー (DDL の SQL コマンド)"),
      ],
      edges: [
        { from: "P", to: "S", label: "読む" },
        { from: "I", to: "S", label: "開く" },
        { from: "V", to: "S", label: "作る" },
      ],
      subgraphs: [],
    });

    // WHEN
    const result = buildModuleView(input, context());

    // THEN
    expect(result.relations.map((relation) => [relation.source, relation.target])).toEqual([
      ["server.session.parser", "server.dict.s"],
      ["ext_i", "server.dict.s"],
      ["ext_v", "server.dict.s"],
    ]);
  });
});
