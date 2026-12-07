import { describe, expect, it } from "vite-plus/test";
import type { PageTexts } from "../c4/texts.ts";
import type { C4Model } from "../c4/types.ts";
import type { ModuleSpec } from "../extract/types.ts";
import { childPages, withChildViews } from "./children.ts";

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
      tls: { document: "tls.md", title: "TLS", after: "a" },
      auth: { document: "auth.md", title: "認証", after: "b" },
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
