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
  it("nests elements in their parents, and writes descriptions in Markdown and looks in style", () => {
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

  it("sizes an element by the length of its name", () => {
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

  it("tags relations with their views, and includes in a view only the relations of its tag", () => {
    // WHEN
    const result = printDsl(model);

    // THEN
    expect(result).toContain("  ext_x -> server.session { #v_session }");
    expect(result).toContain("    exclude * -> * where tag is not #v_session");
  });

  it("writes a relation joining a round trip as a two-way arrow, and LikeC4 puts arrowheads on both ends", async () => {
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

  it("writes a relation laid out backward with its source and target swapped, with the arrowhead on the original target's side", async () => {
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

  it("writes a relation with a color as a solid line of the color, and leaves the other relations with the default line", async () => {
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

  it("draws the relations between the same two elements separately", () => {
    // WHEN
    const result = printDsl(model);

    // THEN
    expect(result).toContain("    include server.session -> server.engine with { multiple true }");
  });

  it("ties a module's view to its element, and writes the diagram's direction and the names and descriptions in the view", () => {
    // WHEN
    const result = printDsl(model);

    // THEN
    expect(result).toContain("  view session of server.session {");
    expect(result).toContain("    autoLayout LeftRight 40 30");
    expect(result).toContain("    include ext_x with { title '実行' size xsmall description '''\n説明\n''' }");
  });

  it("writes a faded element with its color, the smallest size and small text, and widens the ranks of its view", async () => {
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

  it("writes the size a view gives an element in place of the one its title needs, and LikeC4 draws it larger", async () => {
    // GIVEN: input(C4Model)
    const input: C4Model = {
      ...model,
      views: model.views.map((view) =>
        view.id === "session"
          ? { ...view, include: [{ fqn: "server.session" }, { fqn: "ext_x", title: "実行", size: "small" }] }
          : view,
      ),
    };

    // WHEN
    const result = printDsl(input);
    const likec4 = await LikeC4.fromSource(result, { printErrors: false });
    const session = (await likec4.layoutedModel()).view("session" as never).$view;

    // THEN
    expect(result).toContain("    include ext_x with { title '実行' size small }");
    expect(likec4.getErrors()).toEqual([]);
    expect(session.nodes.find((node) => node.id === "ext_x")?.style.size).toBe("sm");
  });

  it("keeps the line break of a view's own title of an element, and LikeC4 draws the title with it", async () => {
    // GIVEN: input(C4Model)
    const input: C4Model = {
      ...model,
      views: model.views.map((view) =>
        view.id === "session"
          ? { ...view, include: [{ fqn: "server.session" }, { fqn: "ext_x", title: "SQL コマンド\nの実行" }] }
          : view,
      ),
    };

    // WHEN
    const result = printDsl(input);
    const likec4 = await LikeC4.fromSource(result, { printErrors: false });
    const session = (await likec4.layoutedModel()).view("session" as never).$view;

    // THEN
    expect(result).toContain("    include ext_x with { title 'SQL コマンド\nの実行' size xsmall }");
    expect(result).toContain("  ext_x = external 'SQL コマンドの実行' {");
    expect(likec4.getErrors()).toEqual([]);
    expect(session.nodes.find((node) => node.id === "ext_x")?.title).toBe("SQL コマンド\nの実行");
  });

  it("writes the view an element's box opens in a view, and LikeC4 makes the box navigate to it", async () => {
    // GIVEN: input(C4Model)
    const input: C4Model = {
      ...model,
      views: model.views.map((view) =>
        view.id === "session"
          ? { ...view, include: [{ fqn: "server.session" }, { fqn: "ext_x", title: "実行", navigateTo: "index" }] }
          : view,
      ),
    };

    // WHEN
    const result = printDsl(input);
    const likec4 = await LikeC4.fromSource(result, { printErrors: false });
    const session = (await likec4.layoutedModel()).view("session" as never).$view;

    // THEN
    expect(result).toContain("    include ext_x with { title '実行' size xsmall navigateTo index }");
    expect(likec4.getErrors()).toEqual([]);
    expect(session.nodes.find((node) => node.id === "ext_x")?.navigateTo).toBe("index");
  });

  it("LikeC4 reads it, and the views draw the elements and relations of the model", async () => {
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
