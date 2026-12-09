import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vite-plus/test";
import { moduleTables, type TableGroup } from "./module-tables.ts";
import type { ModuleSpec } from "./types.ts";

const table = (title: string) =>
  [`${title}の欄は次のとおり`, "", "| 欄 | 大きさ | 意味 |", "| --- | --- | --- |", "| a | 1 | x |", ""].join("\n");

const module = (dir: string): ModuleSpec => ({
  entry: { name: dir, description: "", dir },
  slug: dir,
  overviewId: dir,
  sources: [],
  parts: [],
});

const write = (root: string, path: string, text: string) => {
  mkdirSync(join(root, path, ".."), { recursive: true });
  writeFileSync(join(root, path), text);
};

describe("moduleTables", () => {
  it("collects the tables of the module's documents, then of its reference documents", () => {
    const root = mkdtempSync(join(tmpdir(), "spec-"));
    write(root, "007_acl/acl.md", table("認証"));
    write(root, "007_acl/README.md", table("読まない"));
    write(root, "007_acl/reference/spec.md", table("参照"));

    // GIVEN: input(ModuleSpec)
    const acl: ModuleSpec = module("007_acl");

    // WHEN
    const result = moduleTables(root, acl);

    // THEN
    expect(result.map((group) => group.tables.map((found) => found.id))).toEqual([
      ["007_acl/acl.md#1", "007_acl/reference/spec.md#1"],
    ]);
  });

  it("collects the tables of the documents of extra outside the module's directory after the module's", () => {
    const root = mkdtempSync(join(tmpdir(), "spec-"));
    write(root, "007_acl/acl.md", table("認証"));
    write(root, "004_session/session.md", table("セッション"));

    // GIVEN: input(ModuleSpec)
    const acl: ModuleSpec = module("007_acl");

    // WHEN
    const result = moduleTables(root, acl, ["007_acl/acl.md", "004_session/session.md"]);

    // THEN
    expect(result.map((group) => group.tables.map((found) => found.id))).toEqual([
      ["007_acl/acl.md#1"],
      ["004_session/session.md#1"],
    ]);
  });

  it("collects the tables of the documents of a page of a document at the root only", () => {
    const root = mkdtempSync(join(tmpdir(), "spec-"));
    write(root, "glossary.md", table("用語"));
    write(root, "ideology.md", table("思想"));

    // GIVEN: input(ModuleSpec)
    const glossary: ModuleSpec = {
      ...module("glossary"),
      entry: { name: "用語集", description: "", dir: undefined },
      documents: ["glossary.md"],
    };

    // WHEN
    const result = moduleTables(root, glossary);

    // THEN
    expect(result.map((group) => group.tables.map((found) => found.id))).toEqual([["glossary.md#1"]]);
  });

  it("splits the storage engine's tables by part, leaving out the parts without tables", () => {
    const root = mkdtempSync(join(tmpdir(), "spec-"));
    write(
      root,
      "011_storage/README.md",
      [
        "## 仕様",
        "",
        "1. ページ: [002_page/](./002_page/README.md)",
        "2. ロック: [007_lock/](./007_lock/README.md)",
      ].join("\n"),
    );
    write(root, "011_storage/002_page/page.md", table("ヘッダー"));
    write(root, "011_storage/007_lock/lock.md", "表なし");

    // GIVEN: input(ModuleSpec)
    const storage: ModuleSpec = module("011_storage");

    // GIVEN: output(TableGroup[])
    const expected: TableGroup[] = [
      {
        part: "ページ",
        tables: [
          { id: "011_storage/002_page/page.md#1", title: "ヘッダー", fields: [{ name: "a", size: "1", meaning: "x" }] },
        ],
        unread: [],
      },
    ];

    // WHEN
    const result = moduleTables(root, storage);

    // THEN
    expect(result).toEqual(expected);
  });
});
