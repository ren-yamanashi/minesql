import { mkdtempSync, readFileSync, writeFileSync } from "node:fs";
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
