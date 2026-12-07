import { describe, expect, it } from "vite-plus/test";
import type { SupportRow, SupportTable } from "../extract/support-tables.ts";
import type { ModuleSpec } from "../extract/types.ts";
import type { SitePage } from "./pages.ts";
import { markCounts, markKind, type SupportSection, withSupport } from "./support.ts";

const source = { file: "docs/specification/errors/errors.md", line: 1 };

const row = (mark: SupportRow["mark"], rows: SupportRow[] = []): SupportRow => ({
  mark,
  name: "a",
  description: "b",
  source,
  rows,
});

const module = (dir: string, slug: string): ModuleSpec => ({
  entry: { name: slug, description: "", dir },
  slug,
  overviewId: "",
  sources: [],
  parts: [],
});

const words = { path: "/support", title: "MySQL への対応", othersHeading: "○/× で表せないもの" };

describe("withSupport", () => {
  it("gives each module's page its own table, and adds the page of support with every table", () => {
    // GIVEN
    const pages: SitePage[] = [
      { path: "/", viewId: "index", title: "Overview" },
      { path: "/storage", viewId: "storage", title: "ストレージエンジン" },
      { path: "/storage/buffer", viewId: "storage/buffer", title: "バッファプール", parent: "/storage" },
      { path: "/errors", viewId: "errors", title: "エラーの一覧", withoutDiagram: true, across: true },
    ];
    const modules = [module("011_storage", "storage"), module("errors", "errors")];
    const tables: SupportTable[] = [
      { directory: "011_storage", rows: [row("○")], others: [] },
      { directory: "errors", rows: [row("×")], others: [{ name: "c", description: "d", source }] },
    ];

    // GIVEN: output(SupportSection[])
    const storage: SupportSection = { path: "/storage", title: "ストレージエンジン", rows: [row("○")], others: [] };
    const errors: SupportSection = {
      path: "/errors",
      title: "エラーの一覧",
      rows: [row("×")],
      others: [{ name: "c", description: "d", source }],
    };

    // WHEN
    const result = withSupport(pages, modules, tables, words);

    // THEN
    expect(result.map((page) => [page.path, page.support?.sections])).toEqual([
      ["/", undefined],
      ["/storage", [storage]],
      ["/storage/buffer", undefined],
      ["/errors", [errors]],
      ["/support", [storage, errors]],
    ]);
    expect(result.at(-1)).toMatchObject({
      viewId: "support",
      title: "MySQL への対応",
      withoutDiagram: true,
      across: true,
      support: { path: "/support", title: "MySQL への対応", othersHeading: "○/× で表せないもの" },
    });
  });

  it("fails listing a table of a directory of no page, and a page that takes the path of the page of support", () => {
    // GIVEN
    const pages: SitePage[] = [{ path: "/support", viewId: "support", title: "x" }];
    const tables: SupportTable[] = [{ directory: "099_none", rows: [row("○")], others: [] }];

    // WHEN
    const result = () => withSupport(pages, [], tables, words);

    // THEN
    expect(result).toThrow("support/099_none.md: 099_none is the directory of no page");
    expect(result).toThrow("another page takes the path /support");
  });
});

describe("markCounts", () => {
  it("counts the marks of the rows at every level", () => {
    // GIVEN
    const rows = [row("一部", [row("○"), row("×", [row("×")])]), row("○")];

    // WHEN
    const result = markCounts(rows);

    // THEN
    expect(result).toEqual({ yes: 2, no: 2, part: 1 });
  });
});

describe("markKind", () => {
  it("names ○ yes, × no and 一部 part", () => {
    // WHEN
    const result = (["○", "×", "一部"] as const).map(markKind);

    // THEN
    expect(result).toEqual(["yes", "no", "part"]);
  });
});
