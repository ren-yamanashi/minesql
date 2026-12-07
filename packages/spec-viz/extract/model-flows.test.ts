import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vite-plus/test";
import { documentLines, withModelFlows } from "./model-flows.ts";
import type { ModelDiagram } from "./models.ts";
import type { FlowGroup } from "./process-flows.ts";
import type { ModuleSpec } from "./types.ts";

function specRoot(): string {
  const root = mkdtempSync(join(tmpdir(), "spec-"));
  mkdirSync(join(root, "002_m"));
  writeFileSync(join(root, "002_m", "README.md"), "- [a](./a.md)\n- [b](./b.md)\n");
  writeFileSync(join(root, "002_m", "a.md"), "# A\n\n## 流れ\n\n- x\n");
  writeFileSync(join(root, "002_m", "b.md"), "# B\n\n## 状態\n\n- 待機 (`idle`): 待つ\n");
  return root;
}
const module = { slug: "m", entry: { name: "M", description: "", dir: "002_m" } } as ModuleSpec;
const model = (id: string, from: string, kind: ModelDiagram["kind"], source: string): ModelDiagram => ({
  id,
  module: "m",
  from: [from],
  kind,
  source,
});
const group: FlowGroup = { flows: [], unread: [], sequences: [], unreadSequences: [], states: [], unreadStates: [] };

describe("documentLines", () => {
  it("gives each of the module's documents its title, sections and the lines of those before it", () => {
    // WHEN
    const result = documentLines(specRoot(), "002_m").map(({ document, title, offset, sections }) => [
      document,
      title,
      offset,
      sections.map((section) => section.id),
    ]);

    // THEN
    expect(result).toEqual([
      ["002_m/a.md", "A", 0, ["002_m/a.md#流れ"]],
      ["002_m/b.md", "B", 6, ["002_m/b.md#状態"]],
    ]);
  });
});

describe("withModelFlows", () => {
  it("adds the module's sequence diagram and state diagram at the heading of their first section", async () => {
    // GIVEN
    const models = [
      model("m/s.md", "002_m/a.md#流れ", "sequenceDiagram", "sequenceDiagram\n    A->>B: x"),
      model("m/t.md", "002_m/b.md#状態", "stateDiagram", "stateDiagram-v2\n    [*] --> idle"),
      model("m/c.md", "002_m/a.md#流れ", "classDiagram", "classDiagram\n    class A"),
    ];

    // WHEN
    const result = await withModelFlows([group], models, specRoot(), module);

    // THEN
    expect(result.errors).toEqual([]);
    expect(result.groups[0]?.sequences.map(({ id, at }) => [id, at])).toEqual([["m/s.md", 3]]);
    expect(result.groups[0]?.states.map(({ id, at, meanings }) => [id, at, meanings.map((m) => m.name)])).toEqual([
      ["m/t.md", 9, ["待機"]],
    ]);
    expect(group.sequences).toEqual([]);
  });

  it("lists a section the module's documents do not have and a diagram mermaid cannot read", async () => {
    // GIVEN
    const models = [
      model("m/s.md", "002_m/a.md#ない", "sequenceDiagram", "sequenceDiagram\n    A->>B: x"),
      model("m/f.md", "002_m/a.md#流れ", "flowchart", "flowchart LR\n    a -->"),
    ];

    // WHEN
    const result = await withModelFlows([], models, specRoot(), module);

    // THEN
    expect(result.errors[0]).toBe("models/m/s.md: 002_m/a.md#ない is not a section of the module's documents");
    expect(result.errors[1]).toMatch(/^models\/m\/f\.md: /);
  });

  it("leaves the trees out of the flows (the page draws them as trees)", async () => {
    // GIVEN
    const models = [model("m/t.md", "002_m/a.md#流れ", "tree", "flowchart TD\n    a --> b")];

    // WHEN
    const result = await withModelFlows([group], models, specRoot(), module);

    // THEN
    expect(result).toEqual({ groups: [group], errors: [] });
  });
});

describe("withModelFlows with at", () => {
  it("places a flowchart at the item of its first section that at names, and leaves the joins out", async () => {
    // GIVEN
    const models = [
      { ...model("m/f.md", "002_m/a.md#流れ", "flowchart", "flowchart TD\n    a --> b"), at: "x" },
      model("m/j.md", "002_m/a.md#流れ", "joins", "joins:\n  from: a\n  to: b\n  by: c"),
    ];

    // WHEN
    const result = await withModelFlows([group], models, specRoot(), module);

    // THEN
    expect(result.errors).toEqual([]);
    expect(result.groups[0]?.flows.map(({ id, at }) => [id, at])).toEqual([["m/f.md", 5]]);
  });

  it("lists words of at that start no item of the first section", async () => {
    // GIVEN
    const models = [{ ...model("m/f.md", "002_m/a.md#流れ", "flowchart", "flowchart TD\n    a --> b"), at: "y" }];

    // WHEN
    const result = await withModelFlows([group], models, specRoot(), module);

    // THEN
    expect(result.errors).toEqual(["models/m/f.md: no one item or paragraph of 002_m/a.md#流れ starts with y"]);
  });
});
