import { describe, expect, it } from "vite-plus/test";
import { fadedHex, neutralColor } from "./colors.ts";
import { withModulePartners } from "./module-partners.ts";
import type { C4Model, C4View } from "./types.ts";

const model: C4Model = {
  colors: { m_session: "#0e7d72", m_parser: "#c2417a", m_dispatcher: "#7a4cd9" },
  elements: [
    { fqn: "server", kind: "system", title: "サーバー" },
    { fqn: "server.session", kind: "container", title: "内部セッション", color: "m_session" },
    { fqn: "server.session.s", kind: "component", title: "内部セッション", color: "m_session" },
    { fqn: "server.session.c", kind: "component", title: "SQL コマンド", color: "m_session" },
    { fqn: "server.session.parser", kind: "container", title: "SQL パーサー", color: "m_parser" },
    { fqn: "server.session.parser.a", kind: "component", title: "AST", color: "m_parser" },
    { fqn: "server.dispatcher", kind: "container", title: "コマンドディスパッチャ", color: "m_dispatcher" },
    { fqn: "server.dispatcher.f", kind: "grouping", title: "セッション" },
    { fqn: "server.dispatcher.f.g", kind: "component", title: "デリゲート", color: "m_dispatcher" },
    { fqn: "ext_c", kind: "external", title: "接続" },
  ],
  relations: [],
  views: [
    {
      id: "index",
      title: "全体像",
      direction: "TB",
      tag: "overview",
      include: [{ fqn: "server" }, { fqn: "server.session" }, { fqn: "server.dispatcher" }],
    },
    {
      id: "session",
      of: "server.session",
      title: "内部セッション",
      direction: "LR",
      tag: "v_session",
      include: [
        { fqn: "server.session" },
        { fqn: "server.session.s", title: "内部セッション" },
        { fqn: "server.session.parser" },
        { fqn: "server.session.c", navigateTo: "parser_sql_command" },
        { fqn: "server.dispatcher" },
        { fqn: "server.dispatcher.f.g" },
      ],
    },
    {
      id: "dispatcher",
      of: "server.dispatcher",
      title: "コマンドディスパッチャ",
      direction: "TB",
      tag: "v_dispatcher",
      include: [{ fqn: "server.dispatcher" }, { fqn: "server.dispatcher.f" }, { fqn: "server.dispatcher.f.g" }],
    },
    {
      id: "dispatcher_2",
      page: "dispatcher",
      title: "デリゲートの相手",
      direction: "TB",
      tag: "v_dispatcher_2",
      include: [{ fqn: "server.dispatcher.f" }, { fqn: "server.dispatcher.f.g" }, { fqn: "ext_c" }],
    },
    {
      id: "parser_ast",
      of: "server.session.parser.a",
      page: "parser/ast",
      title: "AST",
      direction: "TB",
      tag: "v_parser_ast",
      include: [{ fqn: "server.session.parser.a" }, { fqn: "server.session.c" }],
    },
  ],
};

describe("withModulePartners", () => {
  it("draws faded, each in its own color made pale, the elements of a module's diagram that the module's element does not hold and the element of another module it holds", () => {
    // GIVEN: output(C4View["include"])
    const expected: C4View["include"] = [
      { fqn: "server.session" },
      { fqn: "server.session.s", title: "内部セッション" },
      { fqn: "server.session.parser", faded: "m_parser_faded" },
      { fqn: "server.session.c", navigateTo: "parser_sql_command" },
      { fqn: "server.dispatcher", faded: "m_dispatcher_faded" },
      { fqn: "server.dispatcher.f.g", faded: "m_dispatcher_faded" },
    ];

    // WHEN
    const result = withModulePartners(model, {});

    // THEN
    expect(result.views[1]?.include).toEqual(expected);
    expect(result.colors).toEqual({
      ...model.colors,
      m_parser_faded: fadedHex("#c2417a"),
      m_dispatcher_faded: fadedHex("#7a4cd9"),
      faded: fadedHex(neutralColor),
    });
  });

  it("draws faded the elements outside names on the page, though the module's element holds them, keeping the page their boxes open", () => {
    // GIVEN: input(Record<string, string[]>)
    const outside = { session: ["server.session.c"], dispatcher: ["server.dispatcher.f"] };

    // WHEN
    const result = withModulePartners(model, outside);

    // THEN
    expect(result.views[1]?.include.find((entry) => entry.fqn === "server.session.c")).toEqual({
      fqn: "server.session.c",
      navigateTo: "parser_sql_command",
      faded: "m_session_faded",
    });
    expect(result.views[2]?.include).toEqual([
      { fqn: "server.dispatcher" },
      { fqn: "server.dispatcher.f", faded: "faded" },
      { fqn: "server.dispatcher.f.g" },
    ]);
  });

  it("draws faded the elements outside the module, and those outside names, in the diagrams drawn below the module's first one too", () => {
    // GIVEN: input(Record<string, string[]>)
    const outside = { dispatcher: ["server.dispatcher.f"] };

    // GIVEN: output(C4View["include"])
    const expected: C4View["include"] = [
      { fqn: "server.dispatcher.f", faded: "faded" },
      { fqn: "server.dispatcher.f.g" },
      { fqn: "ext_c", faded: "faded" },
    ];

    // WHEN
    const result = withModulePartners(model, outside);

    // THEN
    expect(result.views[3]?.include).toEqual(expected);
  });

  it("leaves as they are the views of pages that draw no module's diagram", () => {
    // WHEN
    const result = withModulePartners(model, {});

    // THEN
    expect(result.views[0]).toBe(model.views[0]);
    expect(result.views[4]).toBe(model.views[4]);
  });

  it("throws, listing every one, for outside of a page that draws no module's diagram, and for an element named twice, the module itself, one outside the module already and one no diagram of the page draws", () => {
    // GIVEN: input(Record<string, string[]>)
    const outside = {
      "parser/ast": ["server.session.c"],
      session: ["server.session.c", "server.session.c", "server.session", "server.session.parser", "server.session.x"],
    };

    // WHEN
    // THEN
    expect(() => withModulePartners(model, outside)).toThrow(
      [
        "the texts do not match the specification:",
        "parser/ast outside: the page draws no module's diagram",
        "session outside: server.session.c is named twice",
        "session outside: server.session is the module itself",
        "session outside: server.session.parser is outside the module already",
        "session outside: server.session.x is in no diagram of the page",
      ].join("\n"),
    );
  });
});
