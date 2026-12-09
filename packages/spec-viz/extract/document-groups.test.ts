import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vite-plus/test";
import { documentGroups, isModuleDocument, outsideDocuments } from "./document-groups.ts";
import { storageDir } from "./spec-data.ts";
import type { ModuleSpec } from "./types.ts";

function specRoot(files: Record<string, string>): string {
  const root = mkdtempSync(join(tmpdir(), "spec-"));
  for (const [file, text] of Object.entries(files)) {
    mkdirSync(join(root, file, ".."), { recursive: true });
    writeFileSync(join(root, file), text);
  }
  return root;
}

describe("documentGroups", () => {
  it("reads the module's documents, then the documents of extra under the module's directory, then those outside it", () => {
    // GIVEN
    const root = specRoot({ "002_m/a.md": "# A\n", "002_m/reference/a_spec.md": "# S\n" });
    const module = { slug: "m", entry: { dir: "002_m" } } as ModuleSpec;

    // WHEN
    const result = documentGroups(root, module, ["002_m/reference/a_spec.md", "003_n/b.md", "002_m/a.md"]);

    // THEN
    expect(result).toEqual([{ documents: ["002_m/a.md", "002_m/reference/a_spec.md", "003_n/b.md"] }]);
  });

  it("reads the documents of a page of a document at the root, not those of a directory", () => {
    // GIVEN
    const root = specRoot({ "glossary.md": "# G\n", "ideology.md": "# I\n" });
    const module = { slug: "glossary", entry: {}, documents: ["glossary.md"] } as ModuleSpec;

    // WHEN
    const result = documentGroups(root, module);

    // THEN
    expect(result).toEqual([{ documents: ["glossary.md"] }]);
  });

  it("reads each of the storage engine's parts in a group of its own, with the documents of extra under the part", () => {
    // GIVEN
    const root = specRoot({
      [`${storageDir}/README.md`]:
        "# S\n\n## 仕様\n\n1. バッファ: [003_buffer/](./003_buffer/README.md)\n2. ページ: [002_page/](./002_page/README.md)\n",
      [`${storageDir}/003_buffer/buffer_pool.md`]: "# B\n",
      [`${storageDir}/003_buffer/reference/buffer_pool_spec.md`]: "# BS\n",
      [`${storageDir}/002_page/page.md`]: "# P\n",
    });
    const module = { slug: "storage", entry: { dir: storageDir } } as ModuleSpec;

    // WHEN
    const result = documentGroups(root, module, [
      `${storageDir}/003_buffer/reference/buffer_pool_spec.md`,
      "004_session/internal_session.md",
    ]);

    // THEN
    expect(result).toEqual([
      {
        part: "バッファ",
        documents: [
          `${storageDir}/003_buffer/buffer_pool.md`,
          `${storageDir}/003_buffer/reference/buffer_pool_spec.md`,
        ],
      },
      { part: "ページ", documents: [`${storageDir}/002_page/page.md`, "004_session/internal_session.md"] },
    ]);
  });
});

describe("isModuleDocument and outsideDocuments", () => {
  it("tells the documents under the module's directory, or of a page at the root, from the others", () => {
    // GIVEN
    const module = { slug: "m", entry: { dir: "002_m" } } as ModuleSpec;
    const glossary = { slug: "glossary", entry: {}, documents: ["glossary.md"] } as ModuleSpec;

    // WHEN
    const result = [
      isModuleDocument(module, "002_m/reference/a_spec.md"),
      isModuleDocument(module, "002_mm/a.md"),
      isModuleDocument(glossary, "glossary.md"),
      isModuleDocument(glossary, "ideology.md"),
    ];

    // THEN
    expect(result).toEqual([true, false, true, false]);
  });

  it("gives the documents outside the directory once each", () => {
    // WHEN
    const result = outsideDocuments(["002_m/a.md", "003_n/b.md", "003_n/b.md", "002_mm/c.md"], "002_m");

    // THEN
    expect(result).toEqual(["003_n/b.md", "002_mm/c.md"]);
  });
});
