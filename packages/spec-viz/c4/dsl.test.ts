import { LikeC4 } from "likec4";
import { describe, expect, it } from "vite-plus/test";
import { printDsl } from "./dsl.ts";
import type { C4Model } from "./types.ts";

const model: C4Model = {
  colors: { m_session: "#0f8a7e" },
  elements: [
    { fqn: "server", kind: "system", title: "サーバー" },
    {
      fqn: "server.session",
      kind: "container",
      title: "内部セッション",
      description: "`実行` する",
      color: "m_session",
    },
    { fqn: "server.engine", kind: "container", title: "ストレージ 'エンジン'", shape: "cylinder" },
    { fqn: "ext_x", kind: "external", title: "SQL コマンドの実行" },
  ],
  relations: [
    {
      id: "server.session -> server.engine",
      source: "server.session",
      target: "server.engine",
      title: "読む",
      tag: "overview",
    },
    {
      id: "server.session -> server.engine (2)",
      source: "server.session",
      target: "server.engine",
      title: "書く",
      tag: "overview",
    },
    { id: "ext_x -> server.session", source: "ext_x", target: "server.session", tag: "v_session" },
  ],
  views: [
    {
      id: "index",
      title: "全体像",
      direction: "TB",
      tag: "overview",
      include: [{ fqn: "server" }, { fqn: "server.session" }, { fqn: "server.engine" }],
    },
    {
      id: "session",
      of: "server.session",
      title: "内部セッション",
      direction: "LR",
      tag: "v_session",
      include: [{ fqn: "server.session" }, { fqn: "ext_x", title: "実行", description: "説明" }],
    },
  ],
};

describe("printDsl", () => {
  it("要素を親の中に入れ子にし、説明を Markdown で、見た目を style で書く", () => {
    // GIVEN: output(string)
    const expected: string = [
      "  server = system 'サーバー' {",
      "    session = container '内部セッション' {",
      "      description '''",
      "`実行` する",
      "'''",
      "      style {",
      "        color m_session",
      "      }",
      "    }",
      "    engine = container 'ストレージ \\'エンジン\\'' {",
      "      style {",
      "        shape cylinder",
      "      }",
      "    }",
      "  }",
    ].join("\n");

    // WHEN
    const result = printDsl(model);

    // THEN
    expect(result).toContain(expected);
  });

  it("要素の大きさを名前の長さで決める", () => {
    // GIVEN: input(C4Model)
    const input: C4Model = {
      ...model,
      elements: [{ fqn: "c", kind: "actor", title: "クライアント (MySQL Shell など)" }],
    };

    // GIVEN: output(string)
    const expected: string = [
      "  c = actor 'クライアント (MySQL Shell など)' {",
      "    style {",
      "      size small",
      "    }",
      "  }",
    ].join("\n");

    // WHEN
    const result = printDsl(input);

    // THEN
    expect(result).toContain(expected);
  });

  it("関係にビューのタグを付け、ビューには自分のタグの関係だけを含める", () => {
    // WHEN
    const result = printDsl(model);

    // THEN
    expect(result).toContain("  ext_x -> server.session { #v_session }");
    expect(result).toContain("    exclude * -> * where tag is not #v_session");
  });

  it("往復をまとめた関係を両向きの矢印で書き、LikeC4 が両端に矢印の頭を付ける", async () => {
    // GIVEN: input(C4Model)
    const input: C4Model = {
      ...model,
      relations: [
        {
          id: "server.session <-> server.engine",
          source: "server.session",
          target: "server.engine",
          title: "読む / 返す",
          tag: "overview",
          bidirectional: true,
        },
      ],
    };

    // WHEN
    const result = printDsl(input);
    const likec4 = await LikeC4.fromSource(result, { printErrors: false });
    const edge = (await likec4.layoutedModel()).view("index" as never).$view.edges[0];

    // THEN
    expect(result).toContain("  server.session <-> server.engine '読む / 返す' { #overview }");
    expect(likec4.getErrors()).toEqual([]);
    expect([edge?.head, edge?.tail]).toEqual(["normal", "normal"]);
  });

  it("逆向きに配置する関係を、元と先を入れ替えて書き、矢印の頭を元の先の側に付ける", async () => {
    // GIVEN: input(C4Model)
    const input: C4Model = {
      ...model,
      relations: [
        {
          id: "server.engine -> server.session",
          source: "server.engine",
          target: "server.session",
          title: "止める",
          tag: "overview",
          laidOutBackward: true,
        },
      ],
    };

    // WHEN
    const result = printDsl(input);
    const likec4 = await LikeC4.fromSource(result, { printErrors: false });
    const edge = (await likec4.layoutedModel()).view("index" as never).$view.edges[0];

    // THEN
    expect(result).toContain(
      "  server.session -> server.engine '止める' { #overview style { head none; tail normal; } }",
    );
    expect(likec4.getErrors()).toEqual([]);
    expect([edge?.source, edge?.target, edge?.head, edge?.tail]).toEqual([
      "server.session",
      "server.engine",
      "none",
      "normal",
    ]);
  });

  it("色を持つ関係を、その色の実線で書き、ほかの関係は既定の線のままにする", async () => {
    // GIVEN: input(C4Model)
    const input: C4Model = {
      ...model,
      relations: [
        {
          id: "server.session -> server.engine",
          source: "server.session",
          target: "server.engine",
          title: "読む",
          tag: "overview",
          color: "red",
        },
        { id: "server.engine -> server.session", source: "server.engine", target: "server.session", tag: "overview" },
      ],
    };

    // WHEN
    const result = printDsl(input);
    const likec4 = await LikeC4.fromSource(result, { printErrors: false });
    const edges = (await likec4.layoutedModel()).view("index" as never).$view.edges;

    // THEN
    expect(result).toContain("  server.session -> server.engine '読む' { #overview style { color red; line solid; } }");
    expect(likec4.getErrors()).toEqual([]);
    expect(edges.map((edge) => [edge.source, edge.color, edge.line])).toEqual([
      ["server.session", "red", "solid"],
      ["server.engine", "gray", "dashed"],
    ]);
  });

  it("同じ 2 つの要素の間の関係を別々に描く", () => {
    // WHEN
    const result = printDsl(model);

    // THEN
    expect(result).toContain("    include server.session -> server.engine with { multiple true }");
  });

  it("モジュールのビューを要素に結びつけ、図の向きとビューでの名前と説明を書く", () => {
    // WHEN
    const result = printDsl(model);

    // THEN
    expect(result).toContain("  view session of server.session {");
    expect(result).toContain("    autoLayout LeftRight 40 30");
    expect(result).toContain("    include ext_x with { title '実行' size xsmall description '''\n説明\n''' }");
  });

  it("薄く描く要素を、その色、一番小さい大きさ、小さい文字で書き、そのビューの段の間を広げる", async () => {
    // GIVEN: input(C4Model)
    const input: C4Model = {
      ...model,
      colors: { ...model.colors, m_session_faded: "#cfe8e5" },
      views: model.views.map((view) =>
        view.id === "session"
          ? {
              ...view,
              include: [
                { fqn: "server.session" },
                {
                  fqn: "ext_x",
                  title: "とても長い名前の要素で、普通の文字の大きさなら大きな箱が要るもの",
                  faded: "m_session_faded",
                },
              ],
            }
          : view,
      ),
    };

    // WHEN
    const result = printDsl(input);
    const likec4 = await LikeC4.fromSource(result, { printErrors: false });
    const session = (await likec4.layoutedModel()).view("session" as never).$view;
    const node = session.nodes.find((candidate) => candidate.id === "ext_x");

    // THEN
    expect(result).toContain(
      "    include ext_x with { title 'とても長い名前の要素で、普通の文字の大きさなら大きな箱が要るもの' size xsmall color m_session_faded textSize xsmall }",
    );
    expect(result).toContain("    autoLayout LeftRight 80 30");
    expect(result).toContain("    autoLayout TopBottom 40 30");
    expect(likec4.getErrors()).toEqual([]);
    expect([node?.color, node?.style.size, node?.style.textSize]).toEqual(["m_session_faded", "xs", "xs"]);
  });

  it("LikeC4 が読めて、ビューにモデルのとおりの要素と関係が描かれる", async () => {
    // WHEN
    const likec4 = await LikeC4.fromSource(printDsl(model), { printErrors: false });
    const layouted = await likec4.layoutedModel();

    // THEN
    expect(likec4.getErrors()).toEqual([]);
    const index = layouted.view("index" as never).$view;
    expect(index.edges.map((edge) => edge.label)).toEqual(["読む", "書く"]);
    expect(index.nodes.find((node) => node.id === "server.engine")?.title).toBe("ストレージ 'エンジン'");
    const session = layouted.view("session" as never).$view;
    expect(session.nodes.find((node) => node.id === "ext_x")?.title).toBe("実行");
  });
});
