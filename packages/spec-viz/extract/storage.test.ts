import { describe, expect, it } from "vite-plus/test";
import type { Flowchart, TitledFlowchart } from "./types.ts";
import { partDescription, partDiagramErrors, partRelationSources, type StoragePart, storageParts } from "./storage.ts";

describe("storageParts", () => {
  it("reads the numbered list of the 仕様 section", () => {
    // GIVEN: input(string)
    const readme: string = [
      "# ストレージエンジン",
      "## 仕様",
      "読む順は次のとおり",
      "",
      "1. サーバーから見た境界: [001_boundary/](./001_boundary/README.md)",
      "2. B+Tree: [004_btree/](./004_btree/README.md)",
    ].join("\n");

    // GIVEN: output(StoragePart[])
    const expected: StoragePart[] = [
      { name: "サーバーから見た境界", dir: "001_boundary" },
      { name: "B+Tree", dir: "004_btree" },
    ];

    // WHEN
    const result = storageParts(readme);

    // THEN
    expect(result).toEqual(expected);
  });
});

describe("partDescription", () => {
  it("returns the paragraphs and bullet lists before the list of documents as Markdown, keeping the nesting", () => {
    // GIVEN: input(string)
    const readme: string = [
      "# 起動",
      "## 仕様",
      "",
      "起動の手順を書く ([redo](../005_redo/README.md) を参照)",
      "",
      "- 起動: 判定する",
      "  - 直す",
      "",
      "1. 論理モデル: [recovery.md](./recovery.md)",
      "   - 対応: [x](./x.md)",
    ].join("\n");

    // WHEN
    const result = partDescription(readme);

    // THEN
    expect(result).toBe("起動の手順を書く (redo を参照)\n- 起動: 判定する\n  - 直す");
  });

  it("returns empty when the section begins with the list of documents", () => {
    // WHEN
    // THEN
    expect(partDescription("# 境界\n## 仕様\n\n1. 論理モデル: [a.md](./a.md)")).toBe("");
  });
});

describe("partRelationSources", () => {
  it("returns, for each subheading of the 部品の関連 section, the heading and its first mermaid, leaving out subheadings without mermaid", () => {
    // GIVEN: input(string)
    const readme: string = [
      "# ストレージエンジン",
      "## 部品の関連",
      "### 行の読み書き",
      "```mermaid",
      "flowchart TD",
      "    A --> B",
      "```",
      "### 説明だけ",
      "図はない",
      "### 起動",
      "起動のときだけ動く",
      "```mermaid",
      "flowchart TD",
      "    C --> A",
      "```",
      "## 次の節",
      "```mermaid",
      "flowchart TD",
      "    X --> Y",
      "```",
    ].join("\n");

    // GIVEN: output({ title: string; mermaid: string }[])
    const expected: { title: string; mermaid: string }[] = [
      { title: "行の読み書き", mermaid: "flowchart TD\n    A --> B" },
      { title: "起動", mermaid: "flowchart TD\n    C --> A" },
    ];

    // WHEN
    const result = partRelationSources(readme);

    // THEN
    expect(result).toEqual(expected);
  });
});

describe("partDiagramErrors", () => {
  const flowchart = (labels: string[]): Flowchart => ({
    direction: "TB",
    vertices: labels.map((label, index) => ({ id: `V${index}`, label, shape: "box" })),
    edges: [],
    subgraphs: [{ id: "se", label: "ストレージエンジン", members: labels.map((_label, index) => `V${index}`) }],
  });
  const parts = [{ name: "バッファプール" }, { name: "redo ログ" }, { name: "DDL" }];

  it("returns nothing when every vertex is a listed part and every part is in some diagram", () => {
    // GIVEN: input(TitledFlowchart[])
    const diagrams: TitledFlowchart[] = [
      { title: "1 つ目", flowchart: flowchart(["バッファプール", "redo ログ"]) },
      { title: "2 つ目", flowchart: flowchart(["DDL", "バッファプール"]) },
    ];

    // WHEN
    // THEN
    expect(partDiagramErrors(parts, diagrams)).toEqual([]);
  });

  it("lists all vertices not in the list and all parts in no diagram", () => {
    // GIVEN: input(TitledFlowchart[])
    const diagrams: TitledFlowchart[] = [
      { title: "1 つ目", flowchart: flowchart(["バッファプール", "ページクリーナー"]) },
      { title: "2 つ目", flowchart: flowchart(["バッファプール"]) },
    ];

    // GIVEN: output(string[])
    const expected: string[] = [
      "1 つ目: the vertex V1 'ページクリーナー' is not a listed part",
      "the part 'redo ログ' is in no diagram of the parts",
      "the part 'DDL' is in no diagram of the parts",
    ];

    // WHEN
    // THEN
    expect(partDiagramErrors(parts, diagrams)).toEqual(expected);
  });
});
