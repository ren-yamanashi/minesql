import { describe, expect, it } from "vite-plus/test";
import {
  badgeTexts,
  bandTexts,
  childTexts,
  compareTexts,
  defaultColumns,
  formulaTexts,
  matrixTexts,
} from "./texts-yaml-parts.ts";

describe("childTexts", () => {
  it("reads each child page's document, title and the drawing it is linked to after", () => {
    // GIVEN
    const value = { auth: { document: "auth.md", title: "認証", after: "a.md#流れ" } };

    // WHEN
    const result = childTexts(value, "w");

    // THEN
    expect(result).toEqual(value);
  });

  it("reads a child page without the drawing it is linked to after", () => {
    // GIVEN
    const value = { "reference/auth-spec": { document: "reference/auth_spec.md", title: "認証の詳細仕様" } };

    // WHEN
    const result = childTexts(value, "w");

    // THEN
    expect(result).toEqual(value);
  });

  it("reads a child page of sections with the element that opens it, and one of the byte tables of sections with the drawings it takes", () => {
    // GIVEN
    const value = {
      server: { sections: ["a.md#サーバー", "a.md#接続"], element: "s.c.s", title: "サーバー" },
      bytes: { tables: ["a.md#サーバー"], drawings: ["m/flags.md", "a.md#サーバー"], title: "並び", after: "a.md#1" },
    };

    // WHEN
    const result = childTexts(value, "w");

    // THEN
    expect(result).toEqual(value);
  });

  it("reads a child page the note of a sequence diagram opens, and one the box of a flowchart opens", () => {
    // GIVEN
    const value = {
      auth: { sections: ["a.md#認証"], stage: { drawing: "a.md#全体像", note: "3. 認証" }, title: "認証" },
      tls: { document: "tls.md", stage: { drawing: "m/flow.md", box: "T" }, title: "TLS" },
    };

    // WHEN
    const result = childTexts(value, "w");

    // THEN
    expect(result).toEqual(value);
  });

  it("reads a child page of drawings alone", () => {
    // GIVEN
    const value = { fields: { drawings: ["m/fields.md", "a.md#構造"], title: "欄", after: "a.md#1" } };

    // WHEN
    const result = childTexts(value, "w");

    // THEN
    expect(result).toEqual(value);
  });

  it("throws for an unknown key", () => {
    // WHEN
    // THEN
    expect(() => childTexts({ auth: { document: "a", title: "b", after: "c", path: "d" } }, "w")).toThrow(
      "w auth: unknown keys path",
    );
  });

  it.each([
    [{ title: "a", after: "b" }, "w x: give one of document, sections or tables, or drawings alone"],
    [
      { document: "a.md", sections: ["a.md#b"], title: "a" },
      "w x: give one of document, sections or tables, or drawings alone",
    ],
    [{ document: "a.md", element: "s.c", title: "a" }, "w x element: only with sections"],
    [{ tables: ["a.md#b"], element: "s.c", title: "a" }, "w x element: only with sections"],
    [
      { sections: ["a.md#b"], element: "s.c", stage: { drawing: "d", note: "n" }, title: "a" },
      "w x: give either element or stage",
    ],
    [{ document: "a.md", stage: { drawing: "d" }, title: "a" }, "w x stage: give one of note or box"],
    [
      { document: "a.md", stage: { drawing: "d", note: "n", box: "b" }, title: "a" },
      "w x stage: give one of note or box",
    ],
    [{ document: "a.md", stage: { note: "n" }, title: "a" }, "w x stage drawing: not a string"],
    [{ document: "a.md", stage: { drawing: "d", note: "n", at: "x" }, title: "a" }, "w x stage: unknown keys at"],
    [{ document: "a.md", stage: "d", title: "a" }, "w x stage: not a mapping"],
  ])("throws for %j", (child, message) => {
    // WHEN
    // THEN
    expect(() => childTexts({ x: child }, "w")).toThrow(message);
  });
});

describe("badgeTexts", () => {
  it("reads the badges of each sequence diagram in order", () => {
    // GIVEN
    const value = { "a.md#流れ": [{ after: "切り替える", participant: "内部セッション", badge: "システム" }] };

    // WHEN
    const result = badgeTexts(value, "w");

    // THEN
    expect(result).toEqual(value);
  });

  it("throws for a badge that is not a list or has an unknown key", () => {
    // WHEN
    // THEN
    expect(() => badgeTexts({ s: { after: "x" } }, "w")).toThrow("w s: not a list");
    expect(() => badgeTexts({ s: [{ after: "x", participant: "p", badge: "b", to: "q" }] }, "w")).toThrow(
      "w s 0: unknown keys to",
    );
  });
});

describe("compareTexts", () => {
  it("reads the columns (the default ones when not given), the rows of cells and the element", () => {
    // GIVEN
    const value = {
      a: {},
      b: { columns: ["前", "後"], rows: [{ left: [{ item: "x" }], right: [{ drawing: "d" }, { table: "t" }] }] },
      c: { element: "server.conn.a" },
    };

    // WHEN
    const result = compareTexts(value, "w");

    // THEN
    expect(result).toEqual({
      a: { columns: defaultColumns },
      b: { columns: ["前", "後"], rows: [{ left: [{ item: "x" }], right: [{ drawing: "d" }, { table: "t" }] }] },
      c: { columns: defaultColumns, element: "server.conn.a" },
    });
  });

  it("throws for columns that are not two and a cell that does not give one of item, drawing or table", () => {
    // WHEN
    // THEN
    expect(() => compareTexts({ a: { columns: ["x"] } }, "w")).toThrow("w a columns: not two");
    expect(() => compareTexts({ a: { rows: [{ left: [{ item: "x", table: "t" }] }] } }, "w")).toThrow(
      "w a rows 0 left 0: give one of item, drawing or table",
    );
  });
});

describe("matrixTexts", () => {
  it("reads the title, the groups of the columns, the values and the marks", () => {
    // GIVEN
    const value = {
      "m/x.md": { title: "表", groups: { 安全: ["TLS"] }, values: { 使える: "yes" }, marks: { a: "b" } },
    };

    // WHEN
    const result = matrixTexts(value, "w");

    // THEN
    expect(result).toEqual(value);
  });

  it("throws for a value that is neither yes nor no", () => {
    // WHEN
    // THEN
    expect(() => matrixTexts({ m: { title: "t", groups: {}, values: { 使える: "maybe" }, marks: {} } }, "w")).toThrow(
      "w m values: 使える not yes or no",
    );
  });
});

describe("bandTexts", () => {
  it("reads a title, or the section and the part a band of another page is placed at", () => {
    // GIVEN
    const value = { "m/x.md": "資格情報", "a.md#1": { in: "b.md#流れ", at: "分解する" } };

    // WHEN
    const result = bandTexts(value, "w");

    // THEN
    expect(result).toEqual(value);
  });

  it("throws for a placement with another key, and for a placement without its part", () => {
    // WHEN
    // THEN
    expect(() => bandTexts({ a: { title: "t", in: "s" } }, "w")).toThrow("w a: give either a title, or in and at");
    expect(() => bandTexts({ a: { in: "s" } }, "w")).toThrow("w a: give either a title, or in and at");
  });
});

describe("formulaTexts", () => {
  it("reads the title, the item and the names of its two formulas", () => {
    // GIVEN
    const value = { "a.md#流れ": { title: "式", item: "`M`:", names: ["応答", "値"] } };

    // WHEN
    const result = formulaTexts(value, "w");

    // THEN
    expect(result).toEqual(value);
  });

  it("throws for names that are not two", () => {
    // WHEN
    // THEN
    expect(() => formulaTexts({ a: { title: "t", item: "i", names: ["x"] } }, "w")).toThrow("w a names: not two");
  });
});
