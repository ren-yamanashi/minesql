import { describe, expect, it } from "vite-plus/test";
import type { PageFlowGroup } from "./flows.ts";
import type { LayoutTable } from "./layouts.ts";
import { pageTables, tableHomes, withTablePages } from "./opened-tables.ts";
import type { PageSequence } from "./sequences.ts";

const table = (id: string, opens?: string): LayoutTable => ({
  id,
  title: id,
  fields: [{ name: "欄", size: "4", meaning: "", ...(opens === undefined ? {} : { opens }) }],
});

const sequence = (opens: string): PageSequence => ({
  id: "a.md#処理の流れ",
  title: "",
  at: 1,
  participants: [],
  boxes: [],
  nodes: [
    {
      kind: "block",
      block: "opt",
      branches: [{ label: "", nodes: [{ kind: "message", from: "C", to: "S", text: "送る", reply: false, opens }] }],
    },
  ],
});

describe("pageTables", () => {
  it("gives the tables of the byte tables, then those drawn as bands among the diagrams of the flows", () => {
    // GIVEN: input({ layouts, flows, mainFlow })
    const group: PageFlowGroup = { flows: [], byteBands: [{ id: "c.md", at: 3, table: table("c.md") }] };
    const page = {
      layouts: [{ tables: [table("p.md#1")] }],
      flows: [group],
      mainFlow: { group: { flows: [], byteBands: [{ id: "m.md", at: 1, table: table("m.md") }] } },
    };

    // WHEN
    const result = pageTables(page);

    // THEN
    expect(result.map((found) => found.id)).toEqual(["p.md#1", "m.md", "c.md"]);
  });
});

describe("tableHomes", () => {
  it("gives each table the page that has it as its own, and a table drawn only as bands the first page that draws it", () => {
    // GIVEN: input({ path, layouts, flows }[])
    const band = { id: "acl.md#1", at: 1, table: table("acl.md#1") };
    const pages = [
      { path: "/connection", flows: [{ flows: [], byteBands: [band, { ...band, id: "c.md", table: table("c.md") }] }] },
      { path: "/protocol", flows: [{ flows: [], byteBands: [{ ...band, id: "c.md", table: table("c.md") }] }] },
      { path: "/acl", layouts: [{ tables: [table("acl.md#1")] }] },
    ];

    // WHEN
    const result = tableHomes(pages);

    // THEN
    expect(Object.fromEntries(result)).toEqual({ "acl.md#1": "/acl", "c.md": "/connection" });
  });
});

describe("withTablePages", () => {
  it("gives a field that opens a table of another page the path of that page, and leaves a field opening its own page's table", () => {
    // GIVEN: input({ path, layouts }[])
    const pages = [
      { path: "/storage/btree", layouts: [{ tables: [table("b.md#1", "p.md#6"), table("b.md#2", "b.md#1")] }] },
      { path: "/storage/page", layouts: [{ tables: [table("p.md#6")] }] },
      { path: "/" },
    ];

    // WHEN
    const result = withTablePages(pages);

    // THEN
    const [first, second] = result[0]?.layouts?.[0]?.tables ?? [];
    expect(first?.fields[0]).toEqual({
      name: "欄",
      size: "4",
      meaning: "",
      opens: "p.md#6",
      opensPage: "/storage/page",
    });
    expect(second?.fields[0]).toEqual({ name: "欄", size: "4", meaning: "", opens: "b.md#1" });
    expect(result.slice(1)).toEqual(pages.slice(1));
  });

  it("gives a message in a block and a field of a band that open a table drawn as a band on another page that page's path", () => {
    // GIVEN: input({ path, flows }[])
    const group: PageFlowGroup = {
      flows: [],
      sequences: [sequence("c.md")],
      byteBands: [{ id: "a.md#1", at: 2, table: table("a.md#1", "c.md") }],
    };
    const pages = [
      { path: "/connection", flows: [group] },
      { path: "/connection/c", flows: [{ flows: [], byteBands: [{ id: "c.md", at: 1, table: table("c.md") }] }] },
    ];

    // WHEN
    const result = withTablePages(pages);

    // THEN
    const [linked] = result[0]?.flows ?? [];
    const [block] = linked?.sequences?.[0]?.nodes ?? [];
    const message = block?.kind === "block" ? block.branches[0]?.nodes[0] : undefined;
    expect(message).toEqual({
      kind: "message",
      from: "C",
      to: "S",
      text: "送る",
      reply: false,
      opens: "c.md",
      opensPage: "/connection/c",
    });
    expect(linked?.byteBands?.[0]?.table.fields[0]?.opensPage).toBe("/connection/c");
  });

  it("links a table both a page's byte tables and a band of another page draw to the page of the byte tables", () => {
    // GIVEN: input({ path, layouts, flows }[])
    const pages = [
      { path: "/connection", flows: [{ flows: [], byteBands: [{ id: "acl.md#1", at: 1, table: table("acl.md#1") }] }] },
      { path: "/protocol", layouts: [{ tables: [table("x.md#1", "acl.md#1")] }] },
      { path: "/acl", layouts: [{ tables: [table("acl.md#1")] }] },
    ];

    // WHEN
    const result = withTablePages(pages);

    // THEN
    expect(result[1]?.layouts?.[0]?.tables[0]?.fields[0]?.opensPage).toBe("/acl");
  });

  it("links a table one page borrows as a band and a later page draws as a band of its own to the later page", () => {
    // GIVEN: input({ path, layouts, flows }[])
    const band = { id: "acl.md#1", at: 1, table: table("acl.md#1") };
    const pages = [
      { path: "/connection", flows: [{ flows: [], byteBands: [band] }] },
      { path: "/protocol", layouts: [{ tables: [table("x.md#1", "acl.md#1")] }] },
      { path: "/acl/format", flows: [{ flows: [], byteBands: [{ ...band, own: true as const }] }] },
    ];

    // WHEN
    const result = withTablePages(pages);

    // THEN
    expect(result[1]?.layouts?.[0]?.tables[0]?.fields[0]?.opensPage).toBe("/acl/format");
  });

  it("throws listing every field and message that opens a table no page has", () => {
    // GIVEN: input({ path, layouts, flows }[])
    const pages = [
      { path: "/storage/btree", layouts: [{ tables: [table("b.md#1", "x.md#1")] }] },
      { path: "/storage/undo", layouts: [{ tables: [table("u.md#1", "y.md#2")] }] },
      { path: "/connection", flows: [{ flows: [], sequences: [sequence("z.md")] }] },
    ];

    // WHEN
    // THEN
    expect(() => withTablePages(pages)).toThrow(
      [
        "the byte tables open tables that no page has:",
        "/storage/btree b.md#1: 欄 opens x.md#1, which no page has",
        "/storage/undo u.md#1: 欄 opens y.md#2, which no page has",
        "/connection a.md#処理の流れ: 送る opens z.md, which no page has",
      ].join("\n"),
    );
  });
});
