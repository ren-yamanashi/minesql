import type { C4Model } from "./types.ts";

export const model: C4Model = {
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

export const views: Record<string, string> = { "parser/sql-command": "parser_cmd" };
export const viewOf = (page: string) => views[page];

export const childPages = [
  { id: "session/cmd", element: "ext_cmd", view: "session_cmd" },
  { id: "session/core", element: "server.session.core", view: "session_core" },
  { id: "parser/lexer", view: "parser_2" },
];

/** The model with the views of the pages of `childPages` too. */
export const withElements: C4Model = {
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
