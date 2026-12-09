import { describe, expect, it } from "vite-plus/test";
import { fadedHex, neutralColor } from "./colors.ts";
import { mergedViews, withElementViews, withMergedViews } from "./element-views.ts";
import type { C4Model, C4View } from "./types.ts";

describe("mergedViews", () => {
  it("merges into the module's first view the diagram of the parts of a document whose 構成要素 no child page shows", () => {
    // GIVEN
    const modules = [
      {
        slug: "conn",
        moreFlowcharts: [
          { document: "c/auth.md" },
          { document: "c/tls.md" },
          { document: "c/x.md" },
          { document: "c/buffer.md", part: "バッファ" },
          {},
        ],
      },
    ];
    const children = [
      { module: "conn", id: "conn/tls", parent: "conn", document: "c/tls.md" },
      { module: "conn", id: "conn/x", parent: "conn", sections: ["c/x.md#構成要素"] },
      { module: "acl", id: "acl/auth", parent: "acl", document: "c/auth.md" },
    ];

    // WHEN
    const result = mergedViews(modules, children);

    // THEN
    expect([...result]).toEqual([["conn_2", "conn"]]);
  });
});

describe("withMergedViews", () => {
  const model = {
    colors: {},
    elements: [],
    relations: [
      { id: "r1", source: "s.c.a", target: "s.c.b", tag: "v_conn_2" },
      { id: "r2", source: "s.c.a", target: "s.c.b", tag: "v_conn_3" },
    ],
    views: [
      { id: "conn", title: "接続", direction: "TB", tag: "v_conn", include: [{ fqn: "s.c.a" }, { fqn: "s.c.b" }] },
      { id: "conn_2", title: "認証", direction: "TB", tag: "v_conn_2", include: [{ fqn: "s.c.b" }, { fqn: "s.c.c" }] },
      { id: "conn_3", title: "TLS", direction: "TB", tag: "v_conn_3", include: [{ fqn: "s.c.a" }] },
    ],
  } as C4Model;

  it("draws the elements and the relations of each merged view in the module's first view, without the merged view", () => {
    // WHEN
    const result = withMergedViews(model, new Map([["conn_2", "conn"]]));

    // THEN
    expect(result).toEqual({
      ...model,
      relations: [{ ...model.relations[0], tag: "v_conn" }, model.relations[1]],
      views: [{ ...model.views[0], include: [{ fqn: "s.c.a" }, { fqn: "s.c.b" }, { fqn: "s.c.c" }] }, model.views[2]],
    });
  });

  it("leaves the model as it is when no view is merged", () => {
    // WHEN
    const result = withMergedViews(model, new Map());

    // THEN
    expect(result).toBe(model);
  });
});

describe("withElementViews", () => {
  const model = {
    colors: { conn: "#2563eb" },
    elements: [
      { fqn: "s", kind: "system", title: "サーバー" },
      { fqn: "s.c", kind: "container", title: "接続", color: "conn" },
      { fqn: "s.c.srv", kind: "component", title: "サーバー部", color: "conn" },
      { fqn: "s.c.srv.l", kind: "component", title: "リスナー", color: "conn" },
      { fqn: "s.c.cli", kind: "component", title: "クライアント", color: "conn" },
      { fqn: "s.c.ses", kind: "component", title: "セッション", color: "conn" },
      { fqn: "s.acl", kind: "container", title: "ACL" },
    ],
    relations: [
      { id: "r1", source: "s.c.srv", target: "s.c.cli", tag: "v_conn" },
      { id: "r2", source: "s.c.srv", target: "s.acl", tag: "v_conn" },
      { id: "r3", source: "s.c.cli", target: "s.c.ses", tag: "v_conn" },
      { id: "r4", source: "s.c.srv", target: "s.c.ses", tag: "v_conn_2" },
    ],
    views: [
      {
        id: "conn",
        of: "s.c",
        title: "接続",
        direction: "LR",
        tag: "v_conn",
        include: [
          { fqn: "s.c" },
          { fqn: "s.c.srv", title: "サーバー\n(Server)" },
          { fqn: "s.c.srv.l" },
          { fqn: "s.c.cli" },
          { fqn: "s.c.ses" },
          { fqn: "s.acl", faded: "faded" },
        ],
      },
    ],
  } as C4Model;
  const child = (id: string, element: string) => ({
    module: "conn",
    id,
    parent: id.slice(0, id.lastIndexOf("/")),
    element,
    view: id.replaceAll("/", "_"),
  });

  it("draws the element strong and larger with, faded, the elements of any module it is joined to and those inside it", () => {
    // WHEN
    const result = withElementViews(model, [child("conn/server", "s.c.srv")]);

    // THEN
    const faded = { fqn: "", faded: "conn_faded" };
    expect({ colors: result.colors, relations: result.relations.slice(4), view: result.views[1] }).toEqual({
      colors: { conn: "#2563eb", conn_faded: fadedHex("#2563eb"), faded: fadedHex(neutralColor) },
      relations: [
        { id: "r1", source: "s.c.srv", target: "s.c.cli", tag: "v_conn_server" },
        { id: "r2", source: "s.c.srv", target: "s.acl", tag: "v_conn_server" },
      ],
      view: {
        id: "conn_server",
        of: "s.c.srv",
        page: "conn/server",
        title: "サーバー(Server)",
        direction: "LR",
        tag: "v_conn_server",
        include: [
          { fqn: "s.c.srv", title: "サーバー\n(Server)", size: "small" },
          { ...faded, fqn: "s.c.srv.l" },
          { ...faded, fqn: "s.c.cli" },
          { fqn: "s.acl", faded: "faded" },
        ],
      },
    });
  });

  it("draws the element at the larger size its title needs", () => {
    // GIVEN
    const title = "SHA256 パスワードキャッシュ (SHA256_password_cache)";
    const view = model.views[0] as C4View;
    const include = view.include.map((entry) => (entry.fqn === "s.c.ses" ? { ...entry, title } : entry));
    const titled = { ...model, views: [{ ...view, include }] };

    // WHEN
    const result = withElementViews(titled, [child("conn/session", "s.c.ses")]);

    // THEN
    expect(result.views[1]?.include[0]).toEqual({ fqn: "s.c.ses", title, size: "medium" });
  });

  it("draws the relations of the element only, not those between the elements it goes with", () => {
    // GIVEN
    const joined = {
      ...model,
      relations: [
        { id: "r1", source: "s.c.cli", target: "s.c.ses", tag: "v_conn" },
        { id: "r2", source: "s.c.cli", target: "s.acl", tag: "v_conn" },
        { id: "r3", source: "s.c.ses", target: "s.acl", tag: "v_conn" },
      ],
    };

    // WHEN
    const result = withElementViews(joined, [child("conn/client", "s.c.cli")]);

    // THEN
    expect(result.relations.slice(3).map(({ id, tag }) => [id, tag])).toEqual([
      ["r1", "v_conn_client"],
      ["r2", "v_conn_client"],
    ]);
  });

  it("draws the element of a page under another element's page from that page's view, strong", () => {
    // WHEN
    const result = withElementViews(model, [
      child("conn/server/listener", "s.c.srv.l"),
      child("conn/server", "s.c.srv"),
    ]);

    // THEN
    expect(result.views.map(({ id, include }) => [id, include])).toEqual([
      ["conn", model.views[0]?.include],
      [
        "conn_server",
        [
          { fqn: "s.c.srv", title: "サーバー\n(Server)", size: "small" },
          { fqn: "s.c.srv.l", faded: "conn_faded" },
          { fqn: "s.c.cli", faded: "conn_faded" },
          { fqn: "s.acl", faded: "faded" },
        ],
      ],
      [
        "conn_server_listener",
        [
          { fqn: "s.c.srv.l", size: "small" },
          { fqn: "s.c.srv", title: "サーバー\n(Server)", faded: "conn_faded" },
        ],
      ],
    ]);
  });

  it("rejects, listing every one, an element that is not in the first view of the page above", () => {
    // WHEN
    const run = () => withElementViews(model, [child("conn/x", "s.c.none"), child("acl/y", "s.acl")]);

    // THEN
    expect(run).toThrow(
      [
        "the texts do not match the specification:",
        "conn/x element: s.c.none is not an element of the first diagram of the page above",
        "acl/y element: s.acl is not an element of the first diagram of the page above",
      ].join("\n"),
    );
  });

  it("leaves the views of the other pages as they are", () => {
    // WHEN
    const result = withElementViews(model, [{ module: "conn", id: "conn/tls", parent: "conn", document: "c/tls.md" }]);

    // THEN
    expect(result).toEqual(model);
  });
});
