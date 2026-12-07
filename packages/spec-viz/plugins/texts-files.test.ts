import { mkdirSync, mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vite-plus/test";
import type { PageTexts } from "../c4/texts.ts";
import { readTexts, writeNewTexts } from "./texts-files.ts";

const page: PageTexts = { elements: { server: "サーバー" }, relations: { "a -> b": "読む" } };

describe("writeNewTexts", () => {
  it("writes the texts of only the pages without a file, and returns the files it wrote", () => {
    const dir = mkdtempSync(join(tmpdir(), "texts-"));
    writeFileSync(join(dir, "index.yaml"), "elements: {}\n");

    // GIVEN: input(Record<string, PageTexts>)
    const texts: Record<string, PageTexts> = { index: page, session: page };

    // WHEN
    const result = writeNewTexts(dir, texts);

    // THEN
    expect(result).toEqual(["session.yaml"]);
    expect(readFileSync(join(dir, "index.yaml"), "utf8")).toBe("elements: {}\n");
  });
});

describe("readTexts", () => {
  it("reads the YAML files of the directory, with their file names as view IDs", () => {
    const dir = mkdtempSync(join(tmpdir(), "texts-"));
    writeNewTexts(dir, { index: page });
    writeFileSync(join(dir, "notes.txt"), "");

    // WHEN
    const result = readTexts(dir);

    // THEN
    expect(result).toEqual({ index: page });
  });
});

describe("readTexts with child pages", () => {
  it("reads the file of each child page a page names from the page's directory, keyed by the page and its name", () => {
    // GIVEN
    const dir = mkdtempSync(join(tmpdir(), "texts-"));
    writeNewTexts(dir, { conn: { ...page, children: { auth: { document: "auth.md", title: "認証", after: "a" } } } });
    mkdirSync(join(dir, "conn"));
    writeNewTexts(join(dir, "conn"), { auth: page });

    // WHEN
    const result = readTexts(dir);

    // THEN
    expect(Object.keys(result)).toEqual(["conn", "conn/auth"]);
    expect(result["conn/auth"]).toEqual(page);
  });

  it("throws for a child page without a file and for a file of no child page", () => {
    // GIVEN
    const missing = mkdtempSync(join(tmpdir(), "texts-"));
    writeNewTexts(missing, {
      conn: { ...page, children: { auth: { document: "auth.md", title: "認証", after: "a" } } },
    });
    const unnamed = mkdtempSync(join(tmpdir(), "texts-"));
    writeNewTexts(unnamed, { conn: page });
    mkdirSync(join(unnamed, "conn"));
    writeNewTexts(join(unnamed, "conn"), { tls: page });
    const deep = mkdtempSync(join(tmpdir(), "texts-"));
    writeNewTexts(deep, { conn: page });
    mkdirSync(join(deep, "conn/reference"), { recursive: true });
    writeNewTexts(join(deep, "conn/reference"), { spec: page });

    // WHEN
    // THEN
    expect(() => readTexts(missing)).toThrow("conn/auth.yaml: the child page auth of conn has no file");
    expect(() => readTexts(unnamed)).toThrow("conn/tls.yaml: no child page of conn has this file");
    expect(() => readTexts(deep)).toThrow("conn/reference/spec.yaml: no child page of conn has this file");
  });

  it("reads the files of the child pages down the child pages, at their paths under the module's directory", () => {
    // GIVEN
    const dir = mkdtempSync(join(tmpdir(), "texts-"));
    const reference = { "reference/spec": { document: "reference/spec.md", title: "詳細" } };
    writeNewTexts(dir, { conn: { ...page, children: { buffer: { document: "b.md", title: "バ", after: "a" } } } });
    mkdirSync(join(dir, "conn/buffer/reference"), { recursive: true });
    writeNewTexts(join(dir, "conn"), { buffer: { ...page, children: reference } });
    writeNewTexts(join(dir, "conn/buffer/reference"), { spec: page });
    writeFileSync(join(dir, "conn/buffer/notes.txt"), "");

    // WHEN
    const result = readTexts(dir);

    // THEN
    expect(Object.keys(result)).toEqual(["conn", "conn/buffer", "conn/buffer/reference/spec"]);
  });
});
