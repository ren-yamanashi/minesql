import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vite-plus/test";
import { documentFlows, type FlowGroup, moduleFlows, type ProcessFlow } from "./process-flows.ts";
import type { ModuleSpec } from "./types.ts";

const mermaid = (source: string) => ["```mermaid", source, "```", ""].join("\n");

const module = (dir: string): ModuleSpec => ({
  entry: { name: dir, description: "", dir },
  slug: dir,
  overviewId: dir,
  sources: [],
  parts: [],
});

const write = (root: string, path: string, text: string) => {
  mkdirSync(join(root, path, ".."), { recursive: true });
  writeFileSync(join(root, path), text);
};

describe("documentFlows", () => {
  it("reads the flowchart of the 処理の流れ section with its vertices, its arrows and their IDs, and its mermaid text", async () => {
    // GIVEN: input(string)
    const source: string = [
      "flowchart TD",
      '    A["受け取る"] --> B{"分岐"}',
      '    B -- "はい" --> C["返す<br/>(1 行)"]',
    ].join("\n");
    const markdown: string = ["# 文書", "", "## 処理の流れ", "", mermaid(source)].join("\n");

    // GIVEN: input(string)
    const document = "003_dispatcher/command_dispatcher.md";

    // GIVEN: output(ProcessFlow[])
    const expected: ProcessFlow[] = [
      {
        id: "003_dispatcher/command_dispatcher.md#処理の流れ",
        at: 5,
        source,
        vertices: [
          { id: "A", label: "受け取る" },
          { id: "B", label: "分岐" },
          { id: "C", label: "返す<br>(1 行)" },
        ],
        arrows: [
          { id: "L_A_B_0", from: "A", to: "B" },
          { id: "L_B_C_0", from: "B", to: "C", label: "はい" },
        ],
      },
    ];

    // WHEN
    const result = await documentFlows(markdown, document);

    // THEN
    expect(result).toEqual({ flows: expected, unread: [] });
  });

  it("tells apart the flowcharts under subheadings by the subheadings, and reads neither sequence diagrams nor the diagram of the parts", async () => {
    // GIVEN: input(string)
    const markdown: string = [
      "# 文書",
      "",
      mermaid("flowchart TD\n    T --> U"),
      "## 構成要素",
      "",
      mermaid("flowchart TD\n    X --> Y"),
      "### 部品",
      "",
      mermaid("flowchart TD\n    V --> S"),
      "## 処理の流れ",
      "",
      "### 検索",
      "",
      mermaid("flowchart TD\n    A --> B"),
      "### コミット",
      "",
      mermaid("sequenceDiagram\n    A->>B: 依頼"),
      "### 挿入",
      "",
      mermaid("graph TD\n    C --> D"),
      mermaid("flowchart TD\n    E --> F"),
      "## 参照",
      "",
      mermaid("flowchart TD\n    Z --> W"),
    ].join("\n");

    // WHEN
    const result = await documentFlows(markdown, "a.md");

    // THEN
    expect(result.flows.map((flow) => [flow.id, flow.heading])).toEqual([
      ["a.md#検索", "検索"],
      ["a.md#挿入", "挿入"],
      ["a.md#挿入 2", "挿入"],
      ["a.md#参照", "参照"],
    ]);
    expect(result.unread).toEqual([]);
  });

  it("returns a flowchart mermaid cannot read with the reason, without drawing it", async () => {
    // GIVEN: input(string)
    const markdown: string = ["## 処理の流れ", "", "### 検索", "", mermaid("flowchart TD\n    A["), ""].join("\n");

    // WHEN
    const result = await documentFlows(markdown, "a.md");

    // THEN
    expect(result.flows).toEqual([]);
    expect(result.unread.map((flow) => flow.id)).toEqual(["a.md#検索"]);
    expect(result.unread[0]?.reason).not.toBe("");
  });
});

describe("moduleFlows", () => {
  it("collects the flowcharts from the documents of the module's directory, and does not read the reference documents", async () => {
    const root = mkdtempSync(join(tmpdir(), "spec-"));
    const flowchart = ["## 処理の流れ", "", mermaid("flowchart TD\n    A --> B")].join("\n");
    write(root, "002_connection/connection_handler.md", flowchart);
    write(root, "002_connection/authentication.md", "## 処理の流れ\n\n" + mermaid("sequenceDiagram\n    A->>B: x"));
    write(root, "002_connection/reference/spec.md", flowchart);

    // GIVEN: input(ModuleSpec)
    const connection: ModuleSpec = module("002_connection");

    // WHEN
    const result = await moduleFlows(root, connection);

    // THEN
    expect(result.map((group) => group.flows.map((flow) => flow.id))).toEqual([
      ["002_connection/connection_handler.md#処理の流れ"],
    ]);
  });

  it("orders the flowcharts and the sequence diagrams of any section by the line read in the order of the documents", async () => {
    const root = mkdtempSync(join(tmpdir(), "spec-"));
    write(root, "002_connection/README.md", "1. [x](./connection_handler.md)\n2. [y](./authentication.md)\n");
    write(
      root,
      "002_connection/connection_handler.md",
      [
        "## スレッドモデル",
        "",
        mermaid("sequenceDiagram\n    A->>B: x"),
        "## 処理の流れ",
        "",
        mermaid("flowchart TD\n    A --> B"),
      ].join("\n"),
    );
    write(root, "002_connection/authentication.md", "## 処理の流れ\n\n" + mermaid("sequenceDiagram\n    C->>D: y"));

    // GIVEN: input(ModuleSpec)
    const connection: ModuleSpec = module("002_connection");

    // WHEN
    const result = await moduleFlows(root, connection);

    // THEN
    expect(
      result.flatMap((group) => [
        ...group.flows.map((flow) => [flow.at, flow.id]),
        ...group.sequences.map((sequence) => [sequence.at, sequence.id]),
      ]),
    ).toEqual([
      [10, "002_connection/connection_handler.md#処理の流れ"],
      [3, "002_connection/connection_handler.md#スレッドモデル"],
      [17, "002_connection/authentication.md#処理の流れ"],
    ]);
  });

  it("collects the state diagrams of any section with the line read in the order of the documents", async () => {
    const root = mkdtempSync(join(tmpdir(), "spec-"));
    write(
      root,
      "002_connection/connection_handler.md",
      [
        "## 処理の流れ",
        "",
        mermaid("flowchart TD\n    A --> B"),
        "## 状態",
        "",
        mermaid("stateDiagram-v2\n    [*] --> a"),
      ].join("\n"),
    );

    // GIVEN: input(ModuleSpec)
    const connection: ModuleSpec = module("002_connection");

    // WHEN
    const result = await moduleFlows(root, connection);

    // THEN
    expect(result.flatMap((group) => group.states.map((state) => [state.at, state.id]))).toEqual([
      [10, "002_connection/connection_handler.md#状態"],
    ]);
  });

  it("gives each diagram, and one mermaid cannot read, the section of the heading right above it", async () => {
    const root = mkdtempSync(join(tmpdir(), "spec-"));
    write(
      root,
      "002_connection/connection_handler.md",
      [
        "## 処理の流れ",
        "",
        "### 受付",
        "",
        mermaid("flowchart TD\n    A --> B"),
        "### 認証",
        "",
        "#### 詳細",
        "",
        mermaid("sequenceDiagram\n    A->>B: x"),
        "### 失敗",
        "",
        mermaid("flowchart TD\n    A["),
        "## 状態",
        "",
        mermaid("stateDiagram-v2\n    [*] --> a"),
      ].join("\n"),
    );

    // GIVEN: input(ModuleSpec)
    const connection: ModuleSpec = module("002_connection");

    // WHEN
    const result = await moduleFlows(root, connection);

    // THEN
    const doc = "002_connection/connection_handler.md";
    expect(
      result.flatMap((group) =>
        [...group.flows, ...group.sequences, ...group.unread, ...group.states].map((drawing) => [
          drawing.id,
          drawing.section,
        ]),
      ),
    ).toEqual([
      [`${doc}#受付`, `${doc}#受付`],
      [`${doc}#詳細`, `${doc}#詳細`],
      [`${doc}#失敗`, `${doc}#失敗`],
      [`${doc}#状態`, `${doc}#状態`],
    ]);
  });

  it("splits the storage engine's diagrams by part, leaving out the parts with neither flowcharts nor sequence diagrams", async () => {
    const root = mkdtempSync(join(tmpdir(), "spec-"));
    write(
      root,
      "011_storage/README.md",
      [
        "## 仕様",
        "",
        "1. 境界: [001_boundary/](./001_boundary/README.md)",
        "2. ページ: [002_page/](./002_page/README.md)",
        "3. バッファプール: [003_buffer/](./003_buffer/README.md)",
      ].join("\n"),
    );
    write(root, "011_storage/001_boundary/boundary.md", "## 処理の流れ\n\n" + mermaid("sequenceDiagram\n    A->>B: x"));
    write(root, "011_storage/002_page/page.md", "## 処理の流れ\n\n手順は文章だけ\n");
    write(
      root,
      "011_storage/003_buffer/buffer_pool.md",
      "## 処理の流れ\n\n### 要求\n\n" + mermaid("flowchart TD\n    A --> B"),
    );

    // GIVEN: input(ModuleSpec)
    const storage: ModuleSpec = module("011_storage");

    // WHEN
    const result: FlowGroup[] = await moduleFlows(root, storage);

    // THEN
    expect(
      result.map((group) => [
        group.part,
        group.flows.map((flow) => flow.id),
        group.sequences.map((sequence) => sequence.id),
      ]),
    ).toEqual([
      ["境界", [], ["011_storage/001_boundary/boundary.md#処理の流れ"]],
      ["バッファプール", ["011_storage/003_buffer/buffer_pool.md#要求"], []],
    ]);
  });
});
