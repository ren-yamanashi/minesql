import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vite-plus/test";
import { acrossModules } from "./across-documents.ts";
import type { ModuleEntry, ModuleSpec } from "./types.ts";

function specRoot(files: Record<string, string>): string {
  const root = mkdtempSync(join(tmpdir(), "spec-"));
  for (const [file, text] of Object.entries(files)) {
    mkdirSync(join(root, file, ".."), { recursive: true });
    writeFileSync(join(root, file), text);
  }
  return root;
}

const entries: ModuleEntry[] = [
  { name: "プロトコル", description: "", dir: "001_protocol" },
  { name: "エグゼキュータ", description: "", dir: "010_executor" },
];

describe("acrossModules", () => {
  it("makes a page of each directory the module table does not name and of each document at the root but README.md and the documents the site does not show", () => {
    // GIVEN
    const root = specRoot({
      "README.md": "# 仕様\n",
      "conventions.md": "# 書き方\n",
      "glossary.md": "# 用語集\n",
      "ideology.md": "# 仕様書の思想\n",
      "001_protocol/x.md": "# X\n",
      "010_executor/executor.md": "# E\n",
      "errors/README.md": "# エラーの一覧\n",
      "errors/errors.md": "# エラーの一覧\n",
      "errors/reference/errors_spec.md": "# 参照資料\n",
      "notes.txt": "",
    });

    // GIVEN: output(ModuleSpec[])
    const expected: ModuleSpec[] = [
      {
        entry: { name: "書き方", description: "", dir: undefined },
        slug: "conventions",
        overviewId: "",
        sources: ["conventions.md"],
        parts: [],
        documents: ["conventions.md"],
      },
      {
        entry: { name: "エラーの一覧", description: "", dir: "errors" },
        slug: "errors",
        overviewId: "",
        sources: ["errors/errors.md"],
        parts: [],
      },
    ];

    // WHEN
    const result = acrossModules(root, entries);

    // THEN
    expect(result).toEqual(expected);
  });

  it("throws for a directory without a document, and for a page that takes the path of a module or of another page", () => {
    // GIVEN
    const root = specRoot({
      "empty/README.md": "# 空\n",
      "protocol.md": "# プロトコル\n",
      "notes/notes.md": "# N\n",
      "notes.md": "# N\n",
    });

    // WHEN
    // THEN
    expect(() => acrossModules(root, entries)).toThrow(
      [
        "the specification's documents outside the modules:",
        "empty: no document for the page /empty",
        "notes.md: another page or a module takes the path /notes",
        "protocol.md: another page or a module takes the path /protocol",
      ].join("\n"),
    );
  });
});
