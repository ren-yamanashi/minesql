import { describe, expect, it } from "vite-plus/test";
import type { PageCompare } from "../site/compare.ts";
import type { LayoutTable } from "../site/layouts.ts";
import type { SitePage } from "../site/pages.ts";
import { destinationsOf } from "./destinations.ts";

const table = (id: string, title: string): LayoutTable => ({ id, title, fields: [] });

const compare: PageCompare = {
  id: "m/a.md#型 (compare)",
  section: "m/a.md#型",
  at: 2,
  columns: ["MySQL の仕様", "MineSQL の仕様"],
  rows: [],
  texts: [],
};

const pages: SitePage[] = [
  { path: "/", viewId: "index", title: "Overview" },
  {
    path: "/m",
    viewId: "m",
    title: "M",
    flows: [
      {
        flows: [],
        specTables: [{ id: "m/a.md#型", title: "型の表", at: 1, tables: [] }],
        trees: [{ id: "m/t.md", title: "木", at: 3, roots: [] }],
        compares: [compare],
      },
    ],
    classes: [{ id: "m/c.md", title: "クラス", source: "", after: "m", classes: [] }],
  },
  {
    path: "/m/bytes",
    viewId: "m/bytes",
    title: "バイト",
    layouts: [{ tables: [table("m/a.md#1", "ヘッダー")] }],
  },
  {
    path: "/p",
    viewId: "p",
    title: "P",
    relation: {
      ends: ["a", "b"],
      parts: { anchors: {} },
      classes: { heading: "", hint: "", diagrams: [{ id: "p/x.md#メッセージ", title: "メッセージ", source: "" }] },
    },
    flows: [{ flows: [], trees: [{ id: "m/t2.md", title: "", at: 0, roots: [] }] }],
  },
  {
    path: "/q",
    viewId: "q",
    title: "Q",
    flows: [{ flows: [], trees: [{ id: "m/t.md", title: "木", at: 0, roots: [] }] }],
  },
];

describe("destinationsOf", () => {
  it("leads a path to its page", () => {
    // WHEN
    const result = destinationsOf(pages)("/m/bytes", "/p");

    // THEN
    expect(result).toEqual({ path: "/m/bytes", title: "バイト" });
  });

  it("leads the id of a byte table to the page that opens it, with the table's title", () => {
    // WHEN
    const result = destinationsOf(pages)("m/a.md#1", "/p");

    // THEN
    expect(result).toEqual({ path: "/m/bytes", title: "バイト", to: { table: "m/a.md#1", title: "ヘッダー" } });
  });

  it("leads the id of a drawing to the page that draws it, and an id that names two drawings to the one drawn first", () => {
    // WHEN
    const destination = destinationsOf(pages);

    // THEN
    expect(destination("m/a.md#型", "/p")).toEqual({
      path: "/m",
      title: "M",
      to: { drawing: "m/a.md#型", title: "型の表" },
    });
    expect(destination("m/c.md", "/p")).toEqual({ path: "/m", title: "M", to: { drawing: "m/c.md", title: "クラス" } });
    expect(destination("p/x.md#メッセージ", "/m")).toEqual({
      path: "/p",
      title: "P",
      to: { drawing: "p/x.md#メッセージ", title: "メッセージ" },
    });
  });

  it("leads an id with the key of the texts after it to the drawing of that key", () => {
    // WHEN
    const result = destinationsOf(pages)("m/a.md#型 tables", "/p");

    // THEN
    expect(result).toEqual({ path: "/m", title: "M", to: { drawing: "m/a.md#型", title: "型の表" } });
  });

  it("says why a link leads nowhere", () => {
    // WHEN
    const destination = destinationsOf(pages);

    // THEN
    expect(destination("/x", "/p")).toEqual({ error: "/x is the path of no page" });
    expect(destination("m/x.md", "/p")).toEqual({ error: "no page draws m/x.md" });
    expect(destination("m/t.md", "/p")).toEqual({ error: "m/t.md is drawn by more than one page: /m, /q" });
    expect(destination("m/a.md#型 compare", "/p")).toEqual({
      error: "m/a.md#型 compare has no title on /m for the link to name",
    });
    expect(destination("m/t2.md", "/m")).toEqual({ error: "m/t2.md has no title on /p for the link to name" });
  });

  it("says a link leads to the page it stands on or to a drawing or a byte table of it", () => {
    // WHEN
    const destination = destinationsOf(pages);

    // THEN
    expect(destination("/m", "/m")).toEqual({ error: "/m is the page itself" });
    expect(destination("m/c.md", "/m")).toEqual({ error: "m/c.md is drawn by the page itself" });
    expect(destination("m/a.md#1", "/m/bytes")).toEqual({ error: "m/a.md#1 is drawn by the page itself" });
  });
});
