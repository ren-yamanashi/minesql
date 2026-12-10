import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vite-plus/test";
import { documentLines, modelStateLists, withModelFlows } from "./model-flows.ts";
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
const ownStates = [
  "# B",
  "",
  "## 状態",
  "",
  "- 接続の状態",
  "  - 終了中 (`closing`): 接続を閉じている",
  "- セッションの状態",
  "  - 認証中 (`authenticating`): 認証している",
  "  - 終了中 (`closing`): セッションを閉じている",
  "",
].join("\n");

describe("documentLines", () => {
  it("gives each document its sections, the lines of those before it in its group, and the group's part", () => {
    // GIVEN
    const groups = [{ documents: ["002_m/a.md", "002_m/b.md"] }, { part: "P", documents: ["002_m/b.md"] }];

    // WHEN
    const result = documentLines(specRoot(), groups).map(({ document, offset, sections, part }) => [
      document,
      offset,
      sections.map((section) => section.id),
      part,
    ]);

    // THEN
    expect(result).toEqual([
      ["002_m/a.md", 0, ["002_m/a.md#流れ"], undefined],
      ["002_m/b.md", 6, ["002_m/b.md#状態"], undefined],
      ["002_m/b.md", 0, ["002_m/b.md#状態"], "P"],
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

  it("adds a model of another module the page draws at its section among the documents the page reads", async () => {
    // GIVEN
    const root = specRoot();
    mkdirSync(join(root, "003_o"));
    writeFileSync(join(root, "003_o", "c.md"), "# C\n\n## 流れ\n\n- y\n");
    const other = {
      ...model("o/s.md", "003_o/c.md#流れ", "sequenceDiagram", "sequenceDiagram\n    A->>B: x"),
      module: "o",
    };

    // WHEN
    const result = await withModelFlows([group], [other], root, module, ["003_o/c.md"]);

    // THEN
    expect(result.errors).toEqual([]);
    expect(result.groups[0]?.sequences.map(({ id, at }) => [id, at])).toEqual([["o/s.md", 15]]);
  });

  it("leaves the trees out of the flows (the page draws them as trees)", async () => {
    // GIVEN
    const models = [model("m/t.md", "002_m/a.md#流れ", "tree", "flowchart TD\n    a --> b")];

    // WHEN
    const result = await withModelFlows([group], models, specRoot(), module);

    // THEN
    expect(result).toEqual({ groups: [group], errors: [] });
  });

  it("draws faded the boxes and the frames of a flowchart its outside names, a frame with the boxes inside it", async () => {
    // GIVEN
    const source = 'flowchart TD\n    a --> b\n    subgraph s ["内部セッション"]\n        b\n    end\n    a --> e';
    const models = [
      { ...model("m/f.md", "002_m/a.md#流れ", "flowchart", source), outside: { s: "session", e: "storage" } },
    ];

    // WHEN
    const result = await withModelFlows([group], models, specRoot(), module);

    // THEN
    expect(result.errors).toEqual([]);
    expect(result.groups[0]?.flows[0]?.faded).toEqual([
      { id: "s", color: "m_session_faded" },
      { id: "b", color: "m_session_faded" },
      { id: "e", color: "m_storage_faded" },
    ]);
  });

  it("lists the boxes of outside that cannot be drawn faded, with the model", async () => {
    // GIVEN
    const models = [
      { ...model("m/f.md", "002_m/a.md#流れ", "flowchart", "flowchart TD\n    a --> b"), outside: { c: "storage" } },
    ];

    // WHEN
    const result = await withModelFlows([group], models, specRoot(), module);

    // THEN
    expect(result.errors).toEqual(["models/m/f.md outside: c is no box or frame of the flowchart"]);
  });

  it("draws faded another part of the module on the page of a part, as the page owner says", async () => {
    // GIVEN
    const source = "flowchart LR\n    a --> b";
    const models = [{ ...model("m/f.md", "002_m/a.md#流れ", "flowchart", source), outside: { b: "m/q" } }];
    const owner = { module: "m", part: "m/p", parts: ["m/p", "m/q"] };

    // WHEN
    const result = await withModelFlows([group], models, specRoot(), module, [], owner);

    // THEN
    expect(result.errors).toEqual([]);
    expect(result.groups[0]?.flows[0]?.faded).toEqual([{ id: "b", color: "m_m_faded" }]);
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

describe("withModelFlows with the model's own placement and names", () => {
  it("places a model at the part its at names, names the states the sections do not, and leaves out a table", async () => {
    // GIVEN
    const models: ModelDiagram[] = [
      { ...model("m/f.md", "002_m/a.md#流れ", "flowchart", "flowchart LR\n    a --> b"), at: "x" },
      {
        ...model("m/t.md", "002_m/b.md#状態", "stateDiagram", "stateDiagram-v2\n    [*] --> idle\n    idle --> busy"),
        states: { idle: "別名", busy: "処理中" },
      },
      model("m/x.md", "002_m/a.md#流れ", "table", "| a |\n| --- |\n| 1 |"),
    ];

    // WHEN
    const result = await withModelFlows([group], models, specRoot(), module);

    // THEN
    expect(result.errors).toEqual([]);
    expect(result.groups[0]?.flows.map(({ id, at }) => [id, at])).toEqual([["m/f.md", 5]]);
    expect(result.groups[0]?.states[0]?.meanings).toEqual([
      { state: "idle", name: "待機", description: "待つ", details: [] },
      { state: "busy", name: "処理中", description: "", details: [] },
    ]);
  });

  it("reads the meanings of the states from the list of the diagram's own states when the sections have one", async () => {
    // GIVEN
    const root = specRoot();
    writeFileSync(join(root, "002_m", "b.md"), ownStates);
    const models = [
      model(
        "m/t.md",
        "002_m/b.md#状態",
        "stateDiagram",
        "stateDiagram-v2\n    [*] --> authenticating\n    authenticating --> closing",
      ),
    ];

    // WHEN
    const result = await withModelFlows([group], models, root, module);

    // THEN
    expect(result.groups[0]?.states[0]?.meanings.map(({ state, description }) => [state, description])).toEqual([
      ["authenticating", "認証している"],
      ["closing", "セッションを閉じている"],
    ]);
  });

  it("lists words of at that name no one part and a named state the diagram does not have", async () => {
    // GIVEN
    const models: ModelDiagram[] = [
      { ...model("m/f.md", "002_m/a.md#流れ", "flowchart", "flowchart LR\n    a --> b"), at: "y" },
      {
        ...model("m/t.md", "002_m/b.md#状態", "stateDiagram", "stateDiagram-v2\n    [*] --> idle"),
        states: { z: "z" },
      },
    ];

    // WHEN
    const result = await withModelFlows([], models, specRoot(), module);

    // THEN
    expect(result.errors).toEqual([
      "models/m/f.md: no one item or paragraph of 002_m/a.md#流れ starts with y",
      "models/m/t.md: z is not a state of the diagram",
    ]);
  });
});

describe("modelStateLists", () => {
  it("gives the list of each section a state diagram of models/ draws as its states, with the section", async () => {
    // GIVEN
    const root = specRoot();
    writeFileSync(join(root, "002_m", "b.md"), ownStates);
    const documents = documentLines(root, [{ documents: ["002_m/a.md", "002_m/b.md"] }]);
    const models = [
      model(
        "m/t.md",
        "002_m/b.md#状態",
        "stateDiagram",
        "stateDiagram-v2\n    [*] --> authenticating\n    authenticating --> closing",
      ),
      model("m/u.md", "002_m/b.md#状態", "stateDiagram", "stateDiagram-v2\n    [*] --> closing"),
      model("m/v.md", "002_m/b.md#状態", "stateDiagram", "stateDiagram-v2\n    [*] --> "),
      model("m/s.md", "002_m/b.md#状態", "sequenceDiagram", "sequenceDiagram\n    A->>B: x"),
    ];

    // WHEN
    const result = await modelStateLists(models, documents);

    // THEN
    expect([...result]).toEqual(["002_m/b.md#状態\nセッションの状態", "002_m/b.md#状態\n接続の状態"]);
  });
});
