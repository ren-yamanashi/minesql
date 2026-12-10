import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vite-plus/test";
import type { FlowOwner } from "./faded-boxes.ts";
import { flowOwner } from "./flow-owners.ts";
import type { ModuleSpec } from "./types.ts";

function specRoot(): string {
  const root = mkdtempSync(join(tmpdir(), "spec-"));
  mkdirSync(join(root, "011_storage"));
  writeFileSync(
    join(root, "011_storage", "README.md"),
    [
      "## 仕様",
      "",
      "1. サーバーから見た境界: [001_boundary/](./001_boundary/README.md)",
      "2. B+Tree: [004_btree/](./004_btree/README.md)",
    ].join("\n"),
  );
  return root;
}
const module = (slug: string, dir: string) => ({ slug, entry: { name: slug, description: "", dir } }) as ModuleSpec;

describe("flowOwner", () => {
  it("gives the storage engine's parts by their directories without numbers, and the part a page of it or below it is of", () => {
    // GIVEN: input(ModuleSpec)
    const storage = module("storage", "011_storage");

    // GIVEN: output(FlowOwner)
    const parts = ["storage/boundary", "storage/btree"];
    const expected: FlowOwner[] = [
      { module: "storage", part: "storage/btree", parts },
      { module: "storage", part: "storage/btree", parts },
      { module: "storage", parts },
    ];

    // WHEN
    const result = ["storage/btree", "storage/btree/layouts", "storage"].map((page) =>
      flowOwner(specRoot(), storage, page),
    );

    // THEN
    expect(result).toEqual(expected);
  });

  it("gives another module no parts", () => {
    // GIVEN: input(ModuleSpec)
    const parser = module("parser", "005_parser");

    // WHEN
    const result = flowOwner(specRoot(), parser, "parser/lexer");

    // THEN
    expect(result).toEqual({ module: "parser", parts: [] });
  });
});
