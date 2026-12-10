import { describe, expect, it } from "vite-plus/test";
import type { PageTexts } from "../c4/texts.ts";
import type { C4Model } from "../c4/types.ts";
import type { HeadingSection } from "../extract/section-lines.ts";
import type { ModuleSpec } from "../extract/types.ts";
import { childPages, elementViewId, withChildViews } from "./children.ts";

const module = {
  slug: "conn",
  entry: { name: "接続", description: "", dir: "002_conn" },
  sources: ["002_conn/handler.md"],
  moreFlowcharts: [{ title: "認証の構成要素", flowchart: {}, document: "002_conn/auth.md" }],
} as unknown as ModuleSpec;
const documents = {
  conn: [
    "002_conn/handler.md",
    "002_conn/auth.md",
    "002_conn/tls.md",
    "002_conn/reference/auth_spec.md",
    "002_conn/part/buffer.md",
    "002_conn/part/reference/buffer_spec.md",
  ],
};
const page = (children?: PageTexts["children"]): PageTexts => ({
  elements: {},
  relations: {},
  ...(children ? { children } : {}),
});
const texts = (children: PageTexts["children"]): Record<string, PageTexts> => ({ conn: page(children) });

describe("childPages", () => {
  it("makes a page of each document the texts name, with the view of the diagram of the document's parts", () => {
    // GIVEN
    const children = {
      auth: { document: "auth.md", title: "認証", after: "b" },
      tls: { document: "tls.md", title: "TLS", after: "a" },
    };

    // WHEN
    const result = childPages([module], texts(children), documents);

    // THEN
    expect(result).toEqual([
      {
        module: "conn",
        id: "conn/auth",
        path: "/conn/auth",
        parent: "conn",
        document: "002_conn/auth.md",
        title: "認証",
        after: "b",
        reference: false,
        view: "conn_2",
      },
      {
        module: "conn",
        id: "conn/tls",
        path: "/conn/tls",
        parent: "conn",
        document: "002_conn/tls.md",
        title: "TLS",
        after: "a",
        reference: false,
      },
    ]);
  });

  it("makes the pages down the child pages' texts, each document relative to the directory of the document above", () => {
    // GIVEN
    const all = {
      conn: page({
        "reference/auth-spec": { document: "reference/auth_spec.md", title: "認証の詳細" },
        buffer: { document: "part/buffer.md", title: "バッファ", after: "a" },
      }),
      "conn/buffer": page({ "reference/spec": { document: "reference/buffer_spec.md", title: "バッファの詳細" } }),
    };

    // WHEN
    const result = childPages([module], all, documents);

    // THEN
    expect(result.map(({ path, parent, document, reference }) => ({ path, parent, document, reference }))).toEqual([
      {
        path: "/conn/reference/auth-spec",
        parent: "conn",
        document: "002_conn/reference/auth_spec.md",
        reference: true,
      },
      { path: "/conn/buffer", parent: "conn", document: "002_conn/part/buffer.md", reference: false },
      {
        path: "/conn/buffer/reference/spec",
        parent: "conn/buffer",
        document: "002_conn/part/reference/buffer_spec.md",
        reference: true,
      },
    ]);
  });

  it("makes a page without a drawing to link after of a document that draws the inside of a part, under the module's page", () => {
    // GIVEN
    const storage = {
      ...module,
      moreFlowcharts: [{ title: "バッファ", flowchart: {}, document: "002_conn/part/buffer.md", part: "バッファ" }],
    } as unknown as ModuleSpec;

    // WHEN
    const result = childPages(
      [storage],
      texts({ buffer: { document: "part/buffer.md", title: "バッファ" } }),
      documents,
    );

    // THEN
    expect(result.map(({ path, after, view }) => ({ path, after, view }))).toEqual([
      { path: "/conn/buffer", after: undefined, view: "conn_2" },
    ]);
  });

  it("rejects a drawing to link after for a page the element of a part opens, and its lack under another page", () => {
    // GIVEN
    const storage = {
      ...module,
      moreFlowcharts: [
        { title: "バッファ", flowchart: {}, document: "002_conn/part/buffer.md", part: "バッファ" },
        { title: "TLS", flowchart: {}, document: "002_conn/tls.md", part: "TLS" },
      ],
    } as unknown as ModuleSpec;
    const all = {
      conn: page({
        buffer: { document: "part/buffer.md", title: "バッファ", after: "a" },
        auth: { document: "auth.md", title: "認証", after: "a" },
      }),
      "conn/auth": page({ tls: { document: "tls.md", title: "TLS" } }),
    };

    // WHEN
    const run = () => childPages([storage], all, documents);

    // THEN
    expect(run).toThrow(
      [
        "the texts do not match the specification:",
        "conn children buffer: the element of the part on the module's diagram opens the page, not a link after a drawing",
        "conn/auth children tls: after is missing",
      ].join("\n"),
    );
  });

  it("rejects listing every mismatch: a document not of the module, a document another page shows, a path another page takes, the drawing to link after, and texts of no page", () => {
    // GIVEN
    const all = {
      conn: page({
        x: { document: "none.md", title: "X", after: "a" },
        y: { document: "handler.md", title: "Y", after: "a" },
        tls: { document: "tls.md", title: "TLS", after: "a" },
        "tls/again": { document: "part/buffer.md", title: "バッファ", after: "a" },
        spec: { document: "reference/auth_spec.md", title: "詳細", after: "a" },
        buffer: { document: "part/buffer.md", title: "バッファ" },
      }),
      "conn/tls": page({
        again: { document: "auth.md", title: "認証", after: "a" },
        dup: { document: "../002_conn/tls.md", title: "TLS", after: "a" },
      }),
      other: page({ z: { document: "z.md", title: "Z", after: "a" } }),
    };

    // WHEN
    const run = () => childPages([module], all, documents);

    // THEN
    expect(run).toThrow(
      [
        "the texts do not match the specification:",
        "conn children x: none.md is not a document of the module",
        "conn children y: handler.md is shown by another page",
        "conn/tls children dup: ../002_conn/tls.md is shown by another page",
        "conn children tls/again: another page has the path /conn/tls/again",
        "conn children spec: a reference document is linked to at the end of the page above, not after a drawing",
        "conn children buffer: after is missing",
        "other children: other is not a page",
      ].join("\n"),
    );
  });

  it("rejects a document, sections and byte tables of a document the site does not show", () => {
    // GIVEN
    const all = texts({
      spec: { document: "../002_connection/reference/authentication_spec.md", title: "詳細" },
      terms: { sections: ["glossary.md#用語"], title: "用語", after: "a" },
      bytes: { tables: ["002_connection/reference/README.md#一覧"], title: "並び", after: "a" },
    });

    // WHEN
    const run = () => childPages([module], all, documents);

    // THEN
    expect(run).toThrow(
      [
        "the texts do not match the specification:",
        "conn children spec: 002_connection/reference/authentication_spec.md is a document the site does not show",
        "conn children terms: glossary.md is a document the site does not show",
        "conn children bytes: 002_connection/reference/README.md is a document the site does not show",
      ].join("\n"),
    );
  });
});

describe("childPages of sections and of byte tables", () => {
  const headings = (document: string): HeadingSection[] =>
    document === "002_conn/handler.md"
      ? [
          { id: "002_conn/handler.md#構成要素", depth: 2, line: 3 },
          { id: "002_conn/handler.md#サーバー", depth: 3, line: 5 },
          { id: "002_conn/handler.md#セッション", depth: 3, line: 9 },
          { id: "002_conn/handler.md#流れ", depth: 2, line: 20 },
        ]
      : document === "002_conn/auth.md"
        ? [
            { id: "002_conn/auth.md#構成要素", depth: 2, line: 3 },
            { id: "002_conn/auth.md#要件", depth: 2, line: 10 },
          ]
        : [];

  it("makes a page of each list of sections, opened by an element or linked after a drawing, in the order the texts of the page above name them, each followed by the pages under it", () => {
    // GIVEN
    const all = {
      conn: page({
        session: { sections: ["002_conn/handler.md#セッション"], element: "s.c.ses", title: "セッション" },
        server: { sections: ["002_conn/handler.md#サーバー"], element: "s.c.srv", title: "サーバー" },
        auth: { sections: ["002_conn/auth.md#構成要素", "002_conn/auth.md#要件"], title: "認証", after: "a" },
      }),
      "conn/server": page({ bytes: { tables: ["002_conn/handler.md#サーバー"], title: "並び", after: "b" } }),
    };

    // WHEN
    const result = childPages([module], all, documents, headings);

    // THEN
    const base = { module: "conn", reference: false };
    expect(result).toEqual([
      {
        ...base,
        id: "conn/session",
        path: "/conn/session",
        parent: "conn",
        title: "セッション",
        sections: ["002_conn/handler.md#セッション"],
        element: "s.c.ses",
        view: "conn_session",
      },
      {
        ...base,
        id: "conn/server",
        path: "/conn/server",
        parent: "conn",
        title: "サーバー",
        sections: ["002_conn/handler.md#サーバー"],
        element: "s.c.srv",
        view: "conn_server",
      },
      {
        ...base,
        id: "conn/server/bytes",
        path: "/conn/server/bytes",
        parent: "conn/server",
        title: "並び",
        tables: ["002_conn/handler.md#サーバー"],
        after: "b",
      },
      {
        ...base,
        id: "conn/auth",
        path: "/conn/auth",
        parent: "conn",
        title: "認証",
        sections: ["002_conn/auth.md#構成要素", "002_conn/auth.md#要件"],
        after: "a",
        view: "conn_2",
      },
    ]);
  });

  it("rejects listing every mismatch: a section of no document, the link and the element, the diagrams at the top, a section two pages show, and byte tables of a section the page above does not show", () => {
    // GIVEN
    const all = {
      conn: page({
        x: { sections: ["002_conn/handler.md#無い"], title: "X", after: "a" },
        y: { sections: ["002_conn/handler.md#サーバー"], element: "s.c.srv", title: "Y", after: "a" },
        z: { sections: ["002_conn/handler.md#セッション"], title: "Z" },
        w: { sections: ["002_conn/auth.md#構成要素"], element: "s.c.a", title: "W" },
        v: { sections: ["002_conn/handler.md#構成要素"], title: "V", after: "a" },
        u: { sections: ["002_conn/handler.md#サーバー"], title: "U", after: "a" },
        auth: { document: "auth.md", title: "認証", after: "a" },
        s: { sections: ["002_conn/auth.md#要件"], title: "S", after: "a" },
      }),
      "conn/v": page({ t: { tables: ["002_conn/auth.md#要件"], title: "T", after: "a" } }),
    };

    // WHEN
    const run = () => childPages([module], all, documents, headings);

    // THEN
    expect(run).toThrow(
      [
        "the texts do not match the specification:",
        "conn children x: 002_conn/handler.md#無い is not a section of the specification",
        "conn children y: the element of the diagram of the page above opens the page, not a link after a drawing",
        "conn children z: after is missing",
        "conn children w: the page draws both the element and the diagram of its document's parts",
        "conn/s sections: 002_conn/auth.md#要件 is shown by another page",
        "conn/v/t tables: 002_conn/auth.md#要件 is not a section the page above shows",
      ].join("\n"),
    );
  });

  it("leaves out of a page's sections those under them another page names", () => {
    // GIVEN
    const all = {
      conn: page({
        parts: { sections: ["002_conn/handler.md#構成要素"], title: "部品", after: "a" },
        server: { sections: ["002_conn/handler.md#サーバー"], element: "s.c.srv", title: "サーバー" },
      }),
    };

    // WHEN
    const result = childPages([module], all, documents, headings);

    // THEN
    expect(result.map(({ id, sections }) => [id, sections])).toEqual([
      ["conn/parts", ["002_conn/handler.md#構成要素", "002_conn/handler.md#セッション"]],
      ["conn/server", ["002_conn/handler.md#サーバー"]],
    ]);
  });

  it("makes a page of drawings alone linked after a drawing of the page above, and rejects one without the link", () => {
    // GIVEN
    const all = { conn: page({ drawn: { drawings: ["conn/m.md"], title: "図", after: "a" } }) };
    const unlinked = { conn: page({ drawn: { drawings: ["conn/m.md"], title: "図" } }) };

    // WHEN
    const result = childPages([module], all, documents, headings);
    const run = () => childPages([module], unlinked, documents, headings);

    // THEN
    expect(result).toEqual([
      {
        module: "conn",
        id: "conn/drawn",
        path: "/conn/drawn",
        parent: "conn",
        drawings: ["conn/m.md"],
        title: "図",
        after: "a",
        reference: false,
      },
    ]);
    expect(run).toThrow("conn children drawn: after is missing");
  });

  it("puts a page of drawings alone where the texts of the page above name it, reading the headings of no document", () => {
    // GIVEN
    const all = {
      conn: page({
        drawn: { drawings: ["conn/m.md"], title: "図", after: "a" },
        server: { sections: ["002_conn/handler.md#サーバー"], element: "s.c.srv", title: "サーバー" },
      }),
    };
    const read = (document: string) => {
      if (!document.endsWith(".md")) throw new Error(`${document} is not a document`);
      return headings(document);
    };

    // WHEN
    const result = childPages([module], all, documents, read).map((child) => child.id);

    // THEN
    expect(result).toEqual(["conn/drawn", "conn/server"]);
  });

  it("rejects a page whose element another page under the same page names, and leaves one under another page", () => {
    // GIVEN
    const all = {
      conn: page({
        server: { sections: ["002_conn/handler.md#サーバー"], element: "s.c.srv", title: "サーバー" },
        twice: { sections: ["002_conn/handler.md#セッション"], element: "s.c.srv", title: "もう一度" },
        auth: { sections: ["002_conn/auth.md#要件"], title: "認証", after: "a" },
      }),
      "conn/auth": page({ server: { sections: ["002_conn/handler.md#流れ"], element: "s.c.srv", title: "下" } }),
    };

    // WHEN
    const run = () => childPages([module], all, documents, headings);

    // THEN
    expect(run).toThrow(
      ["the texts do not match the specification:", "conn/twice element: s.c.srv opens another page"].join("\n"),
    );
  });

  it("makes a page of a document and a page of sections that a stage of a flow of the page above opens, without a drawing to link after", () => {
    // GIVEN
    const all = {
      conn: page({
        tls: { document: "tls.md", stage: { drawing: "002_conn/handler.md#流れ", note: "2." }, title: "TLS" },
        session: {
          sections: ["002_conn/handler.md#セッション"],
          stage: { drawing: "conn/flow.md", box: "S" },
          title: "セッション",
        },
      }),
    };

    // WHEN
    const result = childPages([module], all, documents, headings);

    // THEN
    expect(result.map(({ id, stage, after }) => ({ id, stage, after }))).toEqual([
      { id: "conn/tls", stage: { drawing: "002_conn/handler.md#流れ", note: "2." }, after: undefined },
      { id: "conn/session", stage: { drawing: "conn/flow.md", box: "S" }, after: undefined },
    ]);
  });

  it("rejects a stage with a drawing to link after, of a reference document, and of the page the element of a part opens", () => {
    // GIVEN
    const storage = {
      ...module,
      moreFlowcharts: [{ title: "バッファ", flowchart: {}, document: "002_conn/part/buffer.md", part: "バッファ" }],
    } as unknown as ModuleSpec;
    const stage = { drawing: "002_conn/handler.md#流れ", note: "2." };
    const all = {
      conn: page({
        buffer: { document: "part/buffer.md", stage, title: "バッファ" },
        spec: { document: "reference/auth_spec.md", stage, title: "詳細" },
        tls: { document: "tls.md", stage, title: "TLS", after: "a" },
        session: { sections: ["002_conn/handler.md#セッション"], stage, title: "セッション", after: "a" },
      }),
    };

    // WHEN
    const run = () => childPages([storage], all, documents, headings);

    // THEN
    expect(run).toThrow(
      [
        "the texts do not match the specification:",
        "conn children buffer: the element of the part on the module's diagram opens the page, not a link from a stage",
        "conn children spec: a reference document is linked to at the end of the page above, not from a stage",
        "conn children tls: the stage of a flow of the page above opens the page, not a link after a drawing",
        "conn children session: the stage of a flow of the page above opens the page, not a link after a drawing",
      ].join("\n"),
    );
  });

  describe("of another module's document", () => {
    const acl = {
      slug: "acl",
      entry: { name: "ACL", description: "", dir: "007_acl" },
      sources: ["007_acl/acl.md"],
    } as unknown as ModuleSpec;
    const both = { ...documents, acl: ["007_acl/acl.md"] };
    const withAcl = (document: string): HeadingSection[] =>
      document === "007_acl/acl.md"
        ? [
            { id: "007_acl/acl.md#アカウント", depth: 2, line: 3 },
            { id: "007_acl/acl.md#権限", depth: 2, line: 9 },
          ]
        : headings(document);

    it("makes a page of sections of another module's document, where the texts of the page above name it, with the drawings it takes", () => {
      // GIVEN
      const all = {
        conn: page({
          rights: { sections: ["007_acl/acl.md#権限"], drawings: ["conn/m.md"], title: "権限", after: "a" },
          server: { sections: ["002_conn/handler.md#サーバー"], element: "s.c.srv", title: "サーバー" },
        }),
      };

      // WHEN
      const result = childPages([module, acl], all, both, withAcl);

      // THEN
      expect(result.map(({ id, sections, drawings }) => [id, sections, drawings])).toEqual([
        ["conn/rights", ["007_acl/acl.md#権限"], ["conn/m.md"]],
        ["conn/server", ["002_conn/handler.md#サーバー"], undefined],
      ]);
    });

    it("rejects a section pages of two modules show, and byte tables of another module's section under a module's page", () => {
      // GIVEN
      const all = {
        conn: page({
          rights: { sections: ["007_acl/acl.md#権限"], title: "権限", after: "a" },
          bytes: { tables: ["007_acl/acl.md#アカウント"], title: "並び", after: "a" },
        }),
        acl: page({ again: { sections: ["007_acl/acl.md#権限"], title: "権限", after: "b" } }),
      };

      // WHEN
      const run = () => childPages([module, acl], all, both, withAcl);

      // THEN
      expect(run).toThrow(
        [
          "the texts do not match the specification:",
          "acl/again sections: 007_acl/acl.md#権限 is shown by another page",
          "conn/bytes tables: 007_acl/acl.md#アカウント is not a section the page above shows",
        ].join("\n"),
      );
    });
  });
});

describe("elementViewId", () => {
  it("names the view of an element's page after the page's texts", () => {
    // WHEN
    // THEN
    expect(elementViewId("connection/auth-handler")).toBe("connection_auth_handler");
  });
});

describe("withChildViews", () => {
  it("draws the view of a child page's document with the child page's texts, leaving the other views as they are", () => {
    // GIVEN
    const model = {
      colors: {},
      elements: [],
      relations: [],
      views: [
        { id: "conn", title: "接続", direction: "TB", tag: "", include: [] },
        { id: "conn_2", title: "認証", direction: "TB", tag: "", include: [] },
      ],
    } as unknown as C4Model;
    const [child] = childPages(
      [module],
      texts({ auth: { document: "auth.md", title: "認証", after: "b" } }),
      documents,
    );

    // WHEN
    const result = withChildViews(model, child ? [child] : []);

    // THEN
    expect(result.views.map((view) => [view.id, view.page])).toEqual([
      ["conn", undefined],
      ["conn_2", "conn/auth"],
    ]);
  });
});
