import { describe, expect, it } from "vite-plus/test";
import { applyTexts, generatedTexts, type PageTexts, parentPage } from "./texts.ts";
import type { C4Model } from "./types.ts";

const model: C4Model = {
  colors: {},
  elements: [
    { fqn: "server", kind: "system", title: "サーバー" },
    { fqn: "server.session", kind: "container", title: "内部セッション", description: "実行する" },
    { fqn: "server.engine", kind: "container", title: "ストレージエンジン", description: "永続化する" },
  ],
  relations: [
    {
      id: "server.session -> server.engine",
      source: "server.session",
      target: "server.engine",
      title: "読む",
      tag: "overview",
    },
    { id: "server.engine -> server.session", source: "server.engine", target: "server.session", tag: "overview" },
    {
      id: "server.session -> server.engine",
      source: "server.session",
      target: "server.engine",
      title: "書く",
      tag: "v_session",
    },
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
      direction: "TB",
      tag: "v_session",
      include: [{ fqn: "server.session", description: "セッションの説明" }, { fqn: "server.engine" }],
    },
  ],
};

const texts: Record<string, PageTexts> = {
  index: {
    elements: { server: "", "server.session": "全体像での説明", "server.engine": "" },
    relations: { "server.session -> server.engine": "読み書き", "server.engine -> server.session": "行" },
  },
  session: {
    elements: { "server.session": "", "server.engine": "構成図での説明" },
    relations: { "server.session -> server.engine": "" },
  },
};

describe("generatedTexts", () => {
  it("returns, for each view, the descriptions of the elements and the names of the relations in the view, empty when there are none", () => {
    // GIVEN: output(Record<string, PageTexts>)
    const expected: Record<string, PageTexts> = {
      index: {
        elements: { server: "", "server.session": "実行する", "server.engine": "永続化する" },
        relations: { "server.session -> server.engine": "読む", "server.engine -> server.session": "" },
      },
      session: {
        elements: { "server.session": "セッションの説明", "server.engine": "永続化する" },
        relations: { "server.session -> server.engine": "書く" },
      },
    };

    // WHEN
    const result = generatedTexts(model);

    // THEN
    expect(result).toEqual(expected);
  });
});

describe("applyTexts", () => {
  it("replaces the descriptions of the elements and the names of the relations with the texts of each page, and draws nothing for an empty text", () => {
    // WHEN
    const result = applyTexts(model, texts);

    // THEN
    expect(result.elements.map((element) => element.description)).toEqual([undefined, undefined, undefined]);
    expect(result.relations.map((relation) => relation.title)).toEqual(["読み書き", "行", undefined]);
    expect(result.views.map((view) => view.include)).toEqual([
      [{ fqn: "server" }, { fqn: "server.session", description: "全体像での説明" }, { fqn: "server.engine" }],
      [{ fqn: "server.session" }, { fqn: "server.engine", description: "構成図での説明" }],
    ]);
  });

  it("throws listing all elements and relations without texts, and all elements, relations and pages not in the specification", () => {
    // GIVEN: input(Record<string, PageTexts>)
    const input: Record<string, PageTexts> = {
      index: {
        elements: { server: "", "server.session": "", "server.engine": "", "server.dict": "" },
        relations: { "server.session -> server.engine": "" },
      },
      unknown: { elements: {}, relations: {} },
    };

    // GIVEN: output(string)
    const expected: string = [
      "the texts do not match the specification:",
      "unknown: no view of the specification has this page",
      "index elements: server.dict is not in the specification",
      "index relations: no text for server.engine -> server.session",
      "session: no texts for the page",
    ].join("\n");

    // WHEN
    // THEN
    expect(() => applyTexts(model, input)).toThrow(expected);
  });
});

describe("the names on a page", () => {
  it("applyTexts draws the elements in the titles of the texts with those names in the page's view", () => {
    // GIVEN: input(Record<string, PageTexts>)
    const input: Record<string, PageTexts> = {
      ...texts,
      session: {
        elements: { "server.session": "", "server.engine": "構成図での説明" },
        relations: { "server.session -> server.engine": "" },
        titles: { "server.engine": "ストレージエンジン (永続化)" },
      },
    };

    // WHEN
    const result = applyTexts(model, input);

    // THEN
    expect(result.views[0]?.include[2]).toEqual({ fqn: "server.engine" });
    expect(result.views[1]?.include[1]).toEqual({
      fqn: "server.engine",
      title: "ストレージエンジン (永続化)",
      description: "構成図での説明",
    });
  });

  it("applyTexts throws when a name is given to an element not in the page's view", () => {
    // GIVEN: input(Record<string, PageTexts>)
    const input: Record<string, PageTexts> = {
      ...texts,
      session: { ...(texts["session"] ?? { elements: {}, relations: {} }), titles: { server: "サーバー全体" } },
    };

    // WHEN
    // THEN
    expect(() => applyTexts(model, input)).toThrow("session titles: server is not in the specification");
  });
});

describe("when a page has two or more views", () => {
  const paged: C4Model = {
    ...model,
    relations: [
      ...model.relations,
      {
        id: "server.engine -> server.session",
        source: "server.engine",
        target: "server.session",
        title: "起こす",
        tag: "v_session_2",
      },
    ],
    views: [
      ...model.views,
      {
        id: "session_2",
        page: "session",
        title: "起動",
        direction: "TB",
        tag: "v_session_2",
        include: [{ fqn: "server.session" }, { fqn: "server.engine" }, { fqn: "server" }],
      },
    ],
  };

  it("generatedTexts joins the elements and relations of the page's views into the texts of one page", () => {
    // GIVEN: output(PageTexts)
    const expected: PageTexts = {
      elements: { "server.session": "セッションの説明", "server.engine": "永続化する", server: "" },
      relations: { "server.session -> server.engine": "書く", "server.engine -> server.session": "起こす" },
    };

    // WHEN
    const result = generatedTexts(paged);

    // THEN
    expect(Object.keys(result)).toEqual(["index", "session"]);
    expect(result["session"]).toEqual(expected);
  });

  it("applyTexts draws every view with the page's texts, giving an element in both views the same description", () => {
    // GIVEN: input(Record<string, PageTexts>)
    const input: Record<string, PageTexts> = {
      index: texts["index"] ?? { elements: {}, relations: {} },
      session: {
        elements: { "server.session": "", "server.engine": "構成図での説明", server: "" },
        relations: { "server.session -> server.engine": "", "server.engine -> server.session": "起動を伝える" },
      },
    };

    // WHEN
    const result = applyTexts(paged, input);

    // THEN
    expect(result.relations.map((relation) => relation.title)).toEqual(["読み書き", "行", undefined, "起動を伝える"]);
    expect(result.views[2]?.include).toEqual([
      { fqn: "server.session" },
      { fqn: "server.engine", description: "構成図での説明" },
      { fqn: "server" },
    ]);
    expect(result.views[1]?.include[1]).toEqual({ fqn: "server.engine", description: "構成図での説明" });
  });

  it("applyTexts gives a view its own title and its own titles and descriptions of elements, leaving the page's other view as the page's texts say", () => {
    // GIVEN: input(Record<string, PageTexts>)
    const input: Record<string, PageTexts> = {
      index: texts["index"] ?? { elements: {}, relations: {} },
      session: {
        elements: { "server.session": "", "server.engine": "構成図での説明", server: "" },
        relations: { "server.session -> server.engine": "", "server.engine -> server.session": "" },
        views: {
          session_2: {
            title: "起動の構成要素",
            titles: { "server.engine": "ストレージ\nエンジン" },
            elements: { "server.engine": "起動での説明" },
          },
        },
      },
    };

    // WHEN
    const result = applyTexts(paged, input);

    // THEN
    expect([result.views[1]?.title, result.views[2]?.title]).toEqual(["内部セッション", "起動の構成要素"]);
    expect(result.views[2]?.include[1]).toEqual({
      fqn: "server.engine",
      title: "ストレージ\nエンジン",
      description: "起動での説明",
    });
    expect(result.views[1]?.include[1]).toEqual({ fqn: "server.engine", description: "構成図での説明" });
  });

  it("applyTexts throws when a view's own texts name a view the page does not have or an element not in the view", () => {
    // GIVEN: input(Record<string, PageTexts>)
    const input: Record<string, PageTexts> = {
      index: texts["index"] ?? { elements: {}, relations: {} },
      session: {
        elements: { "server.session": "", "server.engine": "", server: "" },
        relations: { "server.session -> server.engine": "", "server.engine -> server.session": "" },
        views: { session_9: { title: "無い図" }, session_2: { elements: { ext_x: "図にない" } } },
      },
    };

    // GIVEN: output(string)
    const expected: string = [
      "the texts do not match the specification:",
      "session views: session_9 is not a view of the page",
      "session views: ext_x is not in session_2",
    ].join("\n");

    // WHEN
    // THEN
    expect(() => applyTexts(paged, input)).toThrow(expected);
  });

  it("applyTexts throws when the page's texts lack an element or relation of the second view", () => {
    // GIVEN: input(Record<string, PageTexts>)
    const input: Record<string, PageTexts> = {
      index: texts["index"] ?? { elements: {}, relations: {} },
      session: texts["session"] ?? { elements: {}, relations: {} },
    };

    // GIVEN: output(string)
    const expected: string = [
      "the texts do not match the specification:",
      "session elements: no text for server",
      "session relations: no text for server.engine -> server.session",
    ].join("\n");

    // WHEN
    // THEN
    expect(() => applyTexts(paged, input)).toThrow(expected);
  });
});

describe("a child page", () => {
  const child: C4Model = {
    ...model,
    views: [
      ...model.views,
      {
        id: "session_2",
        page: "session/auth",
        title: "認証",
        direction: "TB",
        tag: "v_auth",
        include: [{ fqn: "server.session" }, { fqn: "server.engine" }],
      },
    ],
  };

  it("parentPage gives the page a child page is under, and none for a page that is no child", () => {
    // WHEN
    const result = [parentPage("session/auth"), parentPage("session")];

    // THEN
    expect(result).toEqual(["session", undefined]);
  });

  it("applyTexts draws an element the child page's texts do not describe with the texts of the page it is under", () => {
    // GIVEN
    const own = {
      ...texts,
      session: { ...texts.session, elements: { ...texts.session?.elements }, titles: { "server.engine": "エンジン" } },
      "session/auth": { elements: { "server.session": "認証での説明" }, relations: {} },
    } as Record<string, PageTexts>;

    // WHEN
    const result = applyTexts(child, own);

    // THEN
    expect(result.views.find((view) => view.id === "session_2")?.include).toEqual([
      { fqn: "server.session", description: "認証での説明" },
      { fqn: "server.engine", title: "エンジン", description: "構成図での説明" },
    ]);
  });

  it("applyTexts takes the texts of a child page without a view, which draw no diagram of the parts", () => {
    // GIVEN
    const own = { ...texts, "session/x-plugin": { elements: {}, relations: {}, purpose: "目的" } };

    // WHEN
    const run = () => applyTexts(model, own, ["session/x-plugin"]);

    // THEN
    expect(run).not.toThrow();
  });

  it("applyTexts throws when the texts of a child page without a view name elements, relations, titles or views", () => {
    // GIVEN
    const own: Record<string, PageTexts> = {
      ...texts,
      "session/x-plugin": {
        elements: { "server.session": "説明" },
        relations: { r: "線" },
        titles: { "server.engine": "エンジン" },
      },
    };

    // WHEN
    const run = () => applyTexts(model, own, ["session/x-plugin"]);

    // THEN
    expect(run).toThrow(
      "session/x-plugin: the page draws no diagram of the parts, but its texts name server.session, r, server.engine",
    );
  });
});
