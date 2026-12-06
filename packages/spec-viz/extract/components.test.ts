import { describe, expect, it } from "vite-plus/test";
import { componentSection } from "./components.ts";

describe("componentSection", () => {
  it("returns the list items and the mermaid before the first subsection", () => {
    const markdown = [
      "# コマンドディスパッチャ",
      "## 構成要素",
      "- ディスパッチャ (Dispatcher): 振り分ける",
      "  - 事前判定: 入れ子は使わない",
      "- リクエストハンドラ: 処理する",
      "",
      "```mermaid",
      'flowchart TD\n    D["ディスパッチャ"] --> H["リクエストハンドラ"]',
      "```",
      "### ディスパッチャ",
      "- 後の節: 使わない",
      "## 次の節",
    ].join("\n");
    expect(componentSection(markdown)).toEqual({
      parts: [
        { name: "ディスパッチャ (Dispatcher)", description: "振り分ける" },
        { name: "リクエストハンドラ", description: "処理する" },
      ],
      mermaid: 'flowchart TD\n    D["ディスパッチャ"] --> H["リクエストハンドラ"]',
    });
  });

  it("returns the list items alone when the section has no mermaid", () => {
    expect(componentSection("## 構成要素\n- AST: 表す")).toEqual({ parts: [{ name: "AST", description: "表す" }] });
  });

  it("returns undefined without a 構成要素 section", () => {
    expect(componentSection("## 概要\n- a: b")).toBeUndefined();
  });
});
