import { describe, expect, it } from "vite-plus/test";
import { elementOpeners, withOpenedBy } from "./opened-by.ts";
import type { C4Model } from "./types.ts";

const model: C4Model = {
  colors: {},
  elements: [
    { fqn: "server", kind: "system", title: "サーバー" },
    { fqn: "server.session", kind: "container", title: "内部セッション" },
    { fqn: "server.session.core", kind: "component", title: "セッションの状態" },
    { fqn: "server.parser", kind: "container", title: "SQL パーサー" },
    { fqn: "server.parser.l", kind: "component", title: "字句解析器" },
    { fqn: "ext_cmd", kind: "external", title: "SQL コマンド" },
    { fqn: "ext_ddl", kind: "external", title: "DDL の SQL コマンド" },
    { fqn: "ext_analyze", kind: "external", title: "ANALYZE TABLE の SQL コマンド" },
  ],
  relations: [],
  views: [
    {
      id: "session",
      of: "server.session",
      title: "内部セッション",
      direction: "TB",
      tag: "v_session",
      include: [{ fqn: "server.session" }, { fqn: "server.session.core" }, { fqn: "ext_cmd", title: "コマンド" }],
    },
    {
      id: "parser",
      of: "server.parser",
      title: "SQL パーサー",
      direction: "TB",
      tag: "v_parser",
      include: [{ fqn: "server.parser.l" }],
    },
    { id: "parser_cmd", page: "parser/sql-command", title: "SQL コマンド", direction: "TB", tag: "v_cmd", include: [] },
    {
      id: "storage",
      page: "storage/boundary",
      title: "境界の構成要素",
      direction: "TB",
      tag: "v_storage",
      include: [{ fqn: "ext_ddl" }, { fqn: "ext_analyze" }],
    },
  ],
};
const views: Record<string, string> = { "parser/sql-command": "parser_cmd" };
const viewOf = (page: string) => views[page];
const childPages = [
  { id: "session/cmd", element: "ext_cmd", view: "session_cmd" },
  { id: "session/core", element: "server.session.core", view: "session_core" },
  { id: "parser/lexer", view: "parser_2" },
];
const withElements: C4Model = {
  ...model,
  views: [
    ...model.views,
    {
      id: "session_cmd",
      of: "ext_cmd",
      page: "session/cmd",
      title: "コマンド",
      direction: "TB",
      tag: "v_session_cmd",
      include: [{ fqn: "ext_cmd" }],
    },
    {
      id: "session_core",
      of: "server.session.core",
      page: "session/core",
      title: "セッションの状態",
      direction: "TB",
      tag: "v_session_core",
      include: [{ fqn: "server.session.core" }, { fqn: "ext_cmd" }],
    },
    {
      id: "parser_2",
      of: "server.parser.l",
      page: "parser/lexer",
      title: "字句解析器",
      direction: "TB",
      tag: "v_parser_2",
      include: [{ fqn: "server.parser.l" }, { fqn: "server.session" }],
    },
  ],
};

describe("withOpenedBy", () => {
  it("makes the box a page names open the view at the page's top, leaving the other boxes as they are", () => {
    // WHEN
    const result = withOpenedBy(model, { "parser/sql-command": { session: "ext_cmd" } }, viewOf);

    // THEN
    expect(result.views[0]?.include).toEqual([
      { fqn: "server.session" },
      { fqn: "server.session.core" },
      { fqn: "ext_cmd", title: "コマンド", navigateTo: "parser_cmd" },
    ]);
    expect(result.views.slice(1)).toEqual(model.views.slice(1));
  });

  it("makes each box of a list a page names open the view at the page's top, leaving the other diagrams as they are", () => {
    // WHEN
    const result = withOpenedBy(model, { "parser/sql-command": { storage: ["ext_ddl", "ext_analyze"] } }, viewOf);

    // THEN
    expect(result.views[3]?.include).toEqual([
      { fqn: "ext_ddl", navigateTo: "parser_cmd" },
      { fqn: "ext_analyze", navigateTo: "parser_cmd" },
    ]);
    expect(result.views.slice(0, 3)).toEqual(model.views.slice(0, 3));
  });

  it("throws, listing every mismatch of the boxes of a list: a page with no view at its top, a view the model does not have, a box the view does not draw, a box that opens a page by itself, a box two pages name, and a box the list names again", () => {
    // GIVEN
    const more: Record<string, string> = { ...views, "parser/again": "parser" };
    const openers = [{ view: "storage", element: "ext_analyze", page: "storage/analyze" }];
    const openedBy = {
      "parser/none": { storage: ["ext_ddl", "ext_analyze"] },
      "parser/again": { storage: ["ext_ddl"] },
      "parser/sql-command": {
        nothing: ["ext_ddl", "ext_analyze"],
        storage: ["ext_ddl", "ext_cmd", "ext_analyze", "ext_ddl"],
      },
    };

    // WHEN
    const run = () => withOpenedBy(model, openedBy, (page) => more[page], openers);

    // THEN
    expect(run).toThrow(
      [
        "the texts do not match the specification:",
        "parser/none openedBy: the page draws no diagram at its top for a box to open",
        "parser/sql-command openedBy nothing: nothing is not a diagram of the site",
        "parser/sql-command openedBy storage: ext_ddl opens another page",
        "parser/sql-command openedBy storage: ext_cmd is not in it",
        "parser/sql-command openedBy storage: ext_analyze opens storage/analyze",
        "parser/sql-command openedBy storage: ext_ddl is named again in the list",
      ].join("\n"),
    );
  });

  it("throws, listing every mismatch: a page with no view at its top, a view the model does not have, a box the view does not draw, and a box two pages name", () => {
    // GIVEN
    const more: Record<string, string> = { ...views, "parser/again": "parser", "parser/third": "parser" };
    const openedBy = {
      "parser/none": { session: "ext_cmd" },
      "parser/sql-command": { nothing: "ext_cmd", session: "server.parser" },
      "parser/again": { session: "ext_cmd" },
      "parser/third": { session: "ext_cmd" },
    };

    // WHEN
    const run = () => withOpenedBy(model, openedBy, (page) => more[page]);

    // THEN
    expect(run).toThrow(
      [
        "the texts do not match the specification:",
        "parser/none openedBy: the page draws no diagram at its top for a box to open",
        "parser/sql-command openedBy nothing: nothing is not a diagram of the site",
        "parser/sql-command openedBy session: server.parser is not in it",
        "parser/third openedBy session: ext_cmd opens another page",
      ].join("\n"),
    );
  });

  it("throws when a page names the box of an element whose page the box opens by itself", () => {
    // GIVEN
    const openers = [{ view: "session", element: "ext_cmd", page: "session/cmd" }];

    // WHEN
    const run = () => withOpenedBy(model, { "parser/sql-command": { session: "ext_cmd" } }, viewOf, openers);

    // THEN
    expect(run).toThrow(
      [
        "the texts do not match the specification:",
        "parser/sql-command openedBy session: ext_cmd opens session/cmd",
      ].join("\n"),
    );
  });

  it("throws when a page names the box of an element on a diagram other than the one of the page above, whose page the box opens by itself", () => {
    // GIVEN
    const openers = elementOpeners(withElements, childPages);

    // WHEN
    const run = () =>
      withOpenedBy(withElements, { "parser/sql-command": { session_core: "ext_cmd" } }, viewOf, openers);

    // THEN
    expect(run).toThrow(
      [
        "the texts do not match the specification:",
        "parser/sql-command openedBy session_core: ext_cmd opens session/cmd",
      ].join("\n"),
    );
  });

  it("throws when a page names the box of a part whose page, with no element, draws the view scoped to the part at its top", () => {
    // GIVEN
    const openers = elementOpeners(withElements, childPages);

    // WHEN
    const run = () =>
      withOpenedBy(withElements, { "parser/sql-command": { parser: "server.parser.l" } }, viewOf, openers);

    // THEN
    expect(run).toThrow(
      [
        "the texts do not match the specification:",
        "parser/sql-command openedBy parser: server.parser.l opens parser/lexer",
      ].join("\n"),
    );
  });

  it("throws when a page names the box of a module, which opens the module's page by itself", () => {
    // GIVEN
    const openers = elementOpeners(withElements, childPages);

    // WHEN
    const run = () =>
      withOpenedBy(withElements, { "parser/sql-command": { parser_2: "server.session" } }, viewOf, openers);

    // THEN
    expect(run).toThrow(
      [
        "the texts do not match the specification:",
        "parser/sql-command openedBy parser_2: server.session opens session",
      ].join("\n"),
    );
  });

  it("makes the box of an element open the element's page when that page names it", () => {
    // GIVEN
    const openers = elementOpeners(withElements, childPages);
    const ownView = (page: string) => (page === "session/cmd" ? "session_cmd" : undefined);

    // WHEN
    const result = withOpenedBy(withElements, { "session/cmd": { session_core: "ext_cmd" } }, ownView, openers);

    // THEN
    expect(result.views[5]?.include).toEqual([
      { fqn: "server.session.core" },
      { fqn: "ext_cmd", navigateTo: "session_cmd" },
    ]);
  });
});

describe("elementOpeners", () => {
  it("lists the box of the element each diagram is scoped to on every other diagram that draws the element, with the page that draws the diagram at its top: a module's page, the page of an element and the page of a part", () => {
    // WHEN
    const result = elementOpeners(withElements, [...childPages, { id: "parser/sql-command", view: "parser_cmd" }]);

    // THEN
    expect(result).toEqual([
      { view: "parser_2", element: "server.session", page: "session" },
      { view: "session", element: "ext_cmd", page: "session/cmd" },
      { view: "session_core", element: "ext_cmd", page: "session/cmd" },
      { view: "session", element: "server.session.core", page: "session/core" },
      { view: "parser", element: "server.parser.l", page: "parser/lexer" },
    ]);
  });
});
