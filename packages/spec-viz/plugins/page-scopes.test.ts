import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vite-plus/test";
import type { TableGroup } from "../extract/module-tables.ts";
import type { FlowGroup } from "../extract/process-flows.ts";
import type { ModuleSpec } from "../extract/types.ts";
import type { ChildPage } from "../site/children.ts";
import { documentOf, moduleDocumentPaths, pageScopes, scopedFlows, scopedTables } from "./page-scopes.ts";

const module = { slug: "conn" } as ModuleSpec;
const other = { slug: "acl" } as ModuleSpec;
const child: ChildPage = {
  module: "conn",
  id: "conn/auth",
  path: "/conn/auth",
  parent: "conn",
  document: "002_conn/auth.md",
  title: "認証",
  after: "a",
  reference: false,
};

describe("moduleDocumentPaths", () => {
  it("lists the documents of the module's directory, then those of the directories under it, down the directories", () => {
    // GIVEN
    const root = mkdtempSync(join(tmpdir(), "spec-"));
    for (const dir of ["002_conn/reference", "002_conn/part/reference"])
      mkdirSync(join(root, dir), { recursive: true });
    for (const file of [
      "002_conn/README.md",
      "002_conn/handler.md",
      "002_conn/reference/handler_spec.md",
      "002_conn/part/buffer.md",
      "002_conn/part/reference/buffer_spec.md",
    ]) {
      writeFileSync(join(root, file), "# x\n");
    }

    // WHEN
    const result = moduleDocumentPaths(root, [{ slug: "conn", entry: { dir: "002_conn" } } as ModuleSpec]);

    // THEN
    expect(result).toEqual({
      conn: [
        "002_conn/handler.md",
        "002_conn/part/buffer.md",
        "002_conn/part/reference/buffer_spec.md",
        "002_conn/reference/handler_spec.md",
      ],
    });
  });

  it("lists the documents of a page of a document at the root as they are given", () => {
    // GIVEN
    const glossary = { slug: "glossary", entry: {}, documents: ["glossary.md"] } as ModuleSpec;

    // WHEN
    const result = moduleDocumentPaths(mkdtempSync(join(tmpdir(), "spec-")), [glossary]);

    // THEN
    expect(result).toEqual({ glossary: ["glossary.md"] });
  });
});

describe("pageScopes", () => {
  it("lets the module's page show the documents but its child pages', and each child page its own", () => {
    // WHEN
    const result = pageScopes([module, other], [child]);

    // THEN
    expect(result.map(({ id, shows }) => [id, shows("002_conn/handler.md"), shows("002_conn/auth.md")])).toEqual([
      ["conn", true, false],
      ["conn/auth", false, true],
      ["acl", true, true],
    ]);
  });
});

describe("documentOf", () => {
  it("returns the document of an id of a section or a drawing", () => {
    // WHEN
    const result = documentOf("002_conn/auth.md#処理の流れ 2");

    // THEN
    expect(result).toBe("002_conn/auth.md");
  });
});

describe("scopedTables and scopedFlows", () => {
  const shows = (document: string) => document === "002_conn/auth.md";

  it("keeps the tables of the documents the page shows, without the groups left with none", () => {
    // GIVEN
    const groups: TableGroup[] = [
      {
        tables: [
          { id: "002_conn/auth.md#1", title: "a", fields: [] },
          { id: "002_conn/handler.md#1", title: "b", fields: [] },
        ],
        unread: [],
      },
      { part: "p", tables: [{ id: "002_conn/handler.md#2", title: "c", fields: [] }], unread: [] },
    ];

    // WHEN
    const result = scopedTables(groups, shows);

    // THEN
    expect(result).toEqual([{ tables: [{ id: "002_conn/auth.md#1", title: "a", fields: [] }], unread: [] }]);
  });

  it("keeps the diagrams of the documents the page shows, without the groups left with none", () => {
    // GIVEN
    const group: FlowGroup = {
      flows: [],
      unread: [{ id: "002_conn/handler.md#流れ", reason: "x" }],
      sequences: [],
      unreadSequences: [{ id: "002_conn/auth.md#流れ", reason: "y" }],
      states: [],
      unreadStates: [],
    };

    // WHEN
    const result = scopedFlows([group, { ...group, unreadSequences: [] }], shows);

    // THEN
    expect(result).toEqual([{ ...group, unread: [] }]);
  });

  it("leaves out the tables and the diagrams the parts of a relation's texts draw", () => {
    // GIVEN
    const tables: TableGroup[] = [
      {
        tables: [
          { id: "002_conn/auth.md#1", title: "a", fields: [] },
          { id: "002_conn/auth.md#2", title: "b", fields: [] },
        ],
        unread: [],
      },
    ];
    const group: FlowGroup = {
      flows: [],
      unread: [],
      sequences: [],
      unreadSequences: [
        { id: "002_conn/auth.md#流れ", reason: "y" },
        { id: "002_conn/auth.md#規則", reason: "z" },
      ],
      states: [],
      unreadStates: [],
    };
    const held = new Set(["002_conn/auth.md#1", "002_conn/auth.md#流れ"]);

    // WHEN
    const result = { tables: scopedTables(tables, shows, held), flows: scopedFlows([group], shows, held) };

    // THEN
    expect(result).toEqual({
      tables: [{ tables: [{ id: "002_conn/auth.md#2", title: "b", fields: [] }], unread: [] }],
      flows: [{ ...group, unreadSequences: [{ id: "002_conn/auth.md#規則", reason: "z" }] }],
    });
  });
});
