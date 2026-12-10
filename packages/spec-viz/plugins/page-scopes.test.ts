import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vite-plus/test";
import type { TableGroup } from "../extract/module-tables.ts";
import type { FlowGroup } from "../extract/process-flows.ts";
import type { ModuleSpec } from "../extract/types.ts";
import type { ChildPage } from "../site/children.ts";
import {
  documentOf,
  moduleDocumentPaths,
  pageScopes,
  scopedFlows,
  scopedTables,
  withoutDiagrams,
  withoutParts,
} from "./page-scopes.ts";

const module = { slug: "conn", entry: { dir: "002_conn" } } as ModuleSpec;
const other = { slug: "acl", entry: { dir: "007_acl" } } as ModuleSpec;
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
  it("lets the module's page show its module's documents but its child pages', and each child page its own", () => {
    // WHEN
    const result = pageScopes([module, other], [child]);

    // THEN
    expect(result.map(({ id, shows }) => [id, shows("002_conn/handler.md"), shows("002_conn/auth.md")])).toEqual([
      ["conn", true, false],
      ["conn/auth", false, true],
      ["acl", false, false],
    ]);
  });

  it("lets a page of drawings alone show no section and name none in its coverage", () => {
    // GIVEN
    const drawn: ChildPage = { ...child, id: "conn/drawn", path: "/conn/drawn", document: undefined };

    // WHEN
    const result = pageScopes([module], [drawn]).map(({ id, owns, covers }) => [
      id,
      owns("002_conn/handler.md#流れ"),
      covers("002_conn/handler.md#流れ"),
    ]);

    // THEN
    expect(result).toEqual([
      ["conn", true, true],
      ["conn/drawn", false, false],
    ]);
  });

  it("lets each page draw the diagrams of the documents it shows, and groups by part on the module's page only", () => {
    // WHEN
    const result = pageScopes([module], [child]);

    // THEN
    expect(
      result.map(({ id, draws, parts }) => [
        id,
        draws("002_conn/handler.md#流れ"),
        draws("002_conn/auth.md#流れ"),
        parts,
      ]),
    ).toEqual([
      ["conn", true, false, true],
      ["conn/auth", false, true, false],
    ]);
  });

  it("lets a page draw its main flow from the document of a page below it, which that page then does not draw", () => {
    // GIVEN
    const mainFlows = { conn: ["002_conn/auth.md#流れ"] };

    // WHEN
    const result = pageScopes([module], [child], mainFlows);

    // THEN
    expect(
      result.map(({ id, draws }) => [id, draws("002_conn/auth.md#流れ"), draws("002_conn/auth.md#ほかの流れ")]),
    ).toEqual([
      ["conn", true, false],
      ["conn/auth", false, true],
    ]);
  });

  it("lets a page draw each of its main flows from the documents of the pages below it", () => {
    // GIVEN
    const mainFlows = { conn: ["002_conn/auth.md#流れ", "002_conn/auth.md#ほかの流れ"] };

    // WHEN
    const result = pageScopes([module], [child], mainFlows);

    // THEN
    expect(
      result.map(({ id, draws }) => [id, draws("002_conn/auth.md#流れ"), draws("002_conn/auth.md#ほかの流れ")]),
    ).toEqual([
      ["conn", true, true],
      ["conn/auth", false, false],
    ]);
  });

  describe("pages of sections and of byte tables", () => {
    const server = "002_conn/handler.md#サーバー";
    const flow = "002_conn/handler.md#流れ";
    const sections: ChildPage = {
      module: "conn",
      id: "conn/server",
      path: "/conn/server",
      parent: "conn",
      sections: [server],
      element: "s.c.s",
      title: "サーバー",
      reference: false,
    };
    const bytes: ChildPage = {
      module: "conn",
      id: "conn/server/bytes",
      path: "/conn/server/bytes",
      parent: "conn/server",
      tables: [server],
      title: "並び",
      after: "a",
      reference: false,
    };
    const scopes = pageScopes([module], [sections, bytes]);
    const of = (id: string) => scopes.find((scope) => scope.id === id);

    it("lets a page of sections show and draw from its sections, and the module's page the rest", () => {
      // WHEN
      const result = scopes.map(({ id, owns, drawsFrom, covers }) => [
        id,
        [owns(server), owns(flow)],
        [drawsFrom(server), drawsFrom(flow)],
        [covers(server), covers(flow)],
      ]);

      // THEN
      expect(result).toEqual([
        ["conn", [false, true], [false, true], [false, true]],
        ["conn/server", [true, false], [true, false], [true, false]],
        ["conn/server/bytes", [false, false], [true, false], [false, false]],
      ]);
    });

    it("lets a page draw the diagrams in the sections it shows, and a page of byte tables none", () => {
      // WHEN
      const result = scopes.map(({ id, draws }) => [id, draws("002_conn/handler.md#x", server), draws("y", flow)]);

      // THEN
      expect(result).toEqual([
        ["conn", false, true],
        ["conn/server", true, false],
        ["conn/server/bytes", false, false],
      ]);
    });

    it("moves the byte tables of the sections of a page of byte tables from the page above to it", () => {
      // WHEN
      const result = scopes.map(({ id, drawsTable, movesTable }) => [id, drawsTable(server), movesTable(server)]);

      // THEN
      expect(result).toEqual([
        ["conn", false, false],
        ["conn/server", false, true],
        ["conn/server/bytes", true, false],
      ]);
    });

    it("moves a byte table of models/ in the sections and a band made of their byte tables to the page of byte tables", () => {
      // GIVEN
      const place = { model: "conn/m.md", module: "conn" };
      const table = { ...place, section: server, byteTable: true, tableSections: [] };
      const band = { ...place, section: flow, byteTable: false, tableSections: [server] };
      const rule = { ...place, section: server, byteTable: false, tableSections: [] };

      // WHEN
      const result = ["conn", "conn/server", "conn/server/bytes"].map((id) =>
        [table, band, rule].map((place) => of(id)?.drawsModel(place)),
      );

      // THEN
      expect(result).toEqual([
        [false, false, false],
        [false, false, true],
        [true, true, false],
      ]);
    });
  });

  describe("pages of sections of another module's document", () => {
    const rights = "007_acl/acl.md#権限";
    const sections: ChildPage = {
      module: "conn",
      id: "conn/rights",
      path: "/conn/rights",
      parent: "conn",
      sections: [rights],
      title: "権限",
      after: "a",
      reference: false,
    };
    const scopes = pageScopes([module, other], [child, sections]);
    const place = (model: string, of: string, section: string) => ({
      model,
      module: of,
      section,
      byteTable: false,
      tableSections: [],
    });

    it("takes the section from the page of the module of its document, which may not name it in its coverage", () => {
      // WHEN
      const result = scopes.map(({ id, owns, covers }) => [id, owns(rights), covers(rights)]);

      // THEN
      expect(result).toEqual([
        ["conn", false, false],
        ["conn/auth", false, false],
        ["conn/rights", true, true],
        ["acl", false, false],
      ]);
    });

    it("draws the models of any module placed in the section, and reads its document on that page only", () => {
      // GIVEN
      const placed = place("acl/rights.md", "acl", rights);
      const elsewhere = place("acl/user.md", "acl", "007_acl/acl.md#アカウント");

      // WHEN
      const result = scopes.map(({ id, drawsModel, children }) => [
        id,
        drawsModel(placed),
        drawsModel(elsewhere),
        children,
      ]);

      // THEN
      expect(result).toEqual([
        ["conn", false, false, ["002_conn/auth.md"]],
        ["conn/auth", false, false, ["002_conn/auth.md"]],
        ["conn/rights", true, false, ["002_conn/auth.md", "007_acl/acl.md"]],
        ["acl", false, true, []],
      ]);
    });
  });

  it("does not let a page draw a main flow of the document of a page that is not below it", () => {
    // GIVEN
    const mainFlows = { "conn/auth": ["002_conn/handler.md#流れ"] };

    // WHEN
    const result = pageScopes([module], [child], mainFlows);

    // THEN
    expect(result.map(({ id, draws }) => [id, draws("002_conn/handler.md#流れ")])).toEqual([
      ["conn", true],
      ["conn/auth", false],
    ]);
  });
});

describe("withoutDiagrams", () => {
  it("draws no diagram left out, of its kind, and the diagrams the scope draws besides", () => {
    // GIVEN
    const [scope] = pageScopes([module], []);
    if (!scope) throw new Error("no scope");
    const leftOut = new Set(["sequences 002_conn/handler.md#流れ"]);

    // WHEN
    const result = withoutDiagrams(scope, leftOut);

    // THEN
    const section = "002_conn/handler.md#流れ";
    expect([
      result.draws(section, section, "sequences"),
      result.draws(section, section, "flows"),
      result.draws("007_acl/a.md#流れ", "007_acl/a.md#流れ", "flows"),
    ]).toEqual([false, true, false]);
  });
});

describe("withoutParts", () => {
  it("removes the part of each group and keeps the rest", () => {
    // GIVEN
    const groups = [{ part: "p", tables: [] }, { tables: [] }];

    // WHEN
    const result = withoutParts(groups);

    // THEN
    expect(result).toEqual([{ tables: [] }, { tables: [] }]);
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
  const drawsTable = (table: string) => shows(documentOf(table));

  it("keeps the tables the page draws, without the groups left with none", () => {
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
    const result = scopedTables(groups, drawsTable);

    // THEN
    expect(result).toEqual([{ tables: [{ id: "002_conn/auth.md#1", title: "a", fields: [] }], unread: [] }]);
  });

  it("keeps the diagrams the page draws, without the groups left with none", () => {
    // GIVEN
    const draws = (drawing: string) => drawing === "002_conn/auth.md#流れ";
    const group: FlowGroup = {
      flows: [],
      unread: [{ id: "002_conn/handler.md#流れ", reason: "x" }],
      sequences: [],
      unreadSequences: [{ id: "002_conn/auth.md#流れ", reason: "y" }],
      states: [],
      unreadStates: [],
    };

    // WHEN
    const result = scopedFlows([group, { ...group, unreadSequences: [] }], draws);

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
    const draws = (drawing: string) => shows(documentOf(drawing));

    // WHEN
    const result = { tables: scopedTables(tables, drawsTable, held), flows: scopedFlows([group], draws, held) };

    // THEN
    expect(result).toEqual({
      tables: [{ tables: [{ id: "002_conn/auth.md#2", title: "b", fields: [] }], unread: [] }],
      flows: [{ ...group, unreadSequences: [{ id: "002_conn/auth.md#規則", reason: "z" }] }],
    });
  });
});
