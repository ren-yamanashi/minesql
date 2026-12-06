import { describe, expect, it } from "vite-plus/test";
import { applyTexts, generatedTexts, type PageTexts } from "./texts.ts";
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
  it("ビューごとに、ビューでの要素の説明と関係の名前を返し、ないものは空にする", () => {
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
  it("要素の説明と関係の名前を、ページごとの文言に置き換え、空の文言では何も描かない", () => {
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

  it("文言のない要素や関係、仕様書にない要素や関係やページがあれば、すべて挙げて例外を投げる", () => {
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

describe("ページでの名前", () => {
  it("applyTexts は、文言の titles にある要素を、そのページのビューでその名前で描く", () => {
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

  it("applyTexts は、ページのビューにない要素の名前があれば例外を投げる", () => {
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

describe("ページに 2 つ以上のビューがあるとき", () => {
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

  it("generatedTexts は、ページのビューの要素と関係を 1 つのページの文言にまとめる", () => {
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

  it("applyTexts は、どのビューもページの文言で描き、両方のビューにある要素に同じ説明を付ける", () => {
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

  it("applyTexts は、ページの文言に 2 つ目のビューの要素や関係がなければ例外を投げる", () => {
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
