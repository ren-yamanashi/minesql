import { describe, expect, it } from "vite-plus/test";
import { withOpenedBy } from "./opened-by.ts";
import type { C4Model } from "./types.ts";

const model: C4Model = {
  colors: {},
  elements: [
    { fqn: "server", kind: "system", title: "サーバー" },
    { fqn: "server.session", kind: "container", title: "内部セッション" },
    { fqn: "server.parser", kind: "container", title: "SQL パーサー" },
    { fqn: "ext_cmd", kind: "external", title: "SQL コマンド" },
  ],
  relations: [],
  views: [
    {
      id: "session",
      of: "server.session",
      title: "内部セッション",
      direction: "TB",
      tag: "v_session",
      include: [{ fqn: "server.session" }, { fqn: "ext_cmd", title: "コマンド" }],
    },
    { id: "parser", of: "server.parser", title: "SQL パーサー", direction: "TB", tag: "v_parser", include: [] },
    { id: "parser_cmd", page: "parser/sql-command", title: "SQL コマンド", direction: "TB", tag: "v_cmd", include: [] },
  ],
};
const views: Record<string, string> = { "parser/sql-command": "parser_cmd" };
const viewOf = (page: string) => views[page];

describe("withOpenedBy", () => {
  it("makes the box a page names open the view at the page's top, leaving the other boxes as they are", () => {
    // WHEN
    const result = withOpenedBy(model, { "parser/sql-command": { session: "ext_cmd" } }, viewOf);

    // THEN
    expect(result.views[0]?.include).toEqual([
      { fqn: "server.session" },
      { fqn: "ext_cmd", title: "コマンド", navigateTo: "parser_cmd" },
    ]);
    expect(result.views.slice(1)).toEqual(model.views.slice(1));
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
});
