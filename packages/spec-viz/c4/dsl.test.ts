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
    { source: "server.session", target: "server.engine", title: "読む", tag: "overview" },
    { source: "server.session", target: "server.engine", title: "書く", tag: "overview" },
    { source: "ext_x", target: "server.session", tag: "v_session" },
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
const dsl = printDsl(model);

describe("printDsl", () => {
  it("prints the elements nested under their parents, with their description as Markdown and their style", () => {
    expect(dsl).toContain(
      [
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
      ].join("\n"),
    );
  });

  it("sizes an element by its title", () => {
    expect(
      printDsl({ ...model, elements: [{ fqn: "c", kind: "actor", title: "クライアント (MySQL Shell など)" }] }),
    ).toContain(
      ["  c = actor 'クライアント (MySQL Shell など)' {", "    style {", "      size small", "    }", "  }"].join("\n"),
    );
  });

  it("tags each relation with its view, and each view keeps its own relations only", () => {
    expect(dsl).toContain("  ext_x -> server.session { #v_session }");
    expect(dsl).toContain("    exclude * -> * where tag is not #v_session");
  });

  it("draws the relations between the same two elements apart", () => {
    expect(dsl).toContain("    include server.session -> server.engine with { multiple true }");
  });

  it("scopes a module's view to its element, in the flowchart's direction, with the view's titles", () => {
    expect(dsl).toContain("  view session of server.session {");
    expect(dsl).toContain("    autoLayout LeftRight 40 30");
    expect(dsl).toContain("    include ext_x with { title '実行' size xsmall description '''\n説明\n''' }");
  });

  it("is a valid LikeC4 model whose views draw what the model says", async () => {
    const likec4 = await LikeC4.fromSource(dsl, { printErrors: false });
    expect(likec4.getErrors()).toEqual([]);
    const layouted = await likec4.layoutedModel();
    const index = layouted.view("index" as never).$view;
    expect(index.edges.map((edge) => edge.label)).toEqual(["読む", "書く"]);
    expect(index.nodes.find((node) => node.id === "server.engine")?.title).toBe("ストレージ 'エンジン'");
    const session = layouted.view("session" as never).$view;
    expect(session.nodes.find((node) => node.id === "ext_x")?.title).toBe("実行");
  });
});
