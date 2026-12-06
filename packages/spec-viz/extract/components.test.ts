import { describe, expect, it } from "vite-plus/test";
import { type ComponentSection, componentSection } from "./components.ts";

describe("componentSection", () => {
  it("最初の小見出しより前の項目と mermaid を返す", () => {
    // GIVEN: input(string)
    const markdown: string = [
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

    // GIVEN: output(ComponentSection)
    const expected: ComponentSection = {
      parts: [
        { name: "ディスパッチャ (Dispatcher)", description: "振り分ける" },
        { name: "リクエストハンドラ", description: "処理する" },
      ],
      mermaid: 'flowchart TD\n    D["ディスパッチャ"] --> H["リクエストハンドラ"]',
    };

    // WHEN
    const result = componentSection(markdown);

    // THEN
    expect(result).toEqual(expected);
  });

  it("節に mermaid がなければ項目だけを返す", () => {
    // GIVEN: output(ComponentSection)
    const expected: ComponentSection = { parts: [{ name: "AST", description: "表す" }] };

    // WHEN
    const result = componentSection("## 構成要素\n- AST: 表す");

    // THEN
    expect(result).toEqual(expected);
  });

  it("構成要素の節がなければ undefined を返す", () => {
    // WHEN
    // THEN
    expect(componentSection("## 概要\n- a: b")).toBeUndefined();
  });
});
