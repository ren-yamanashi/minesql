import { describe, expect, it } from "vite-plus/test";
import { componentDiagram } from "./components.ts";

const modules = [{ name: "内部セッション", description: ["実行する"] }];

describe("componentDiagram", () => {
  it("describes mermaid nodes by the list item of the same name, else by the module of the same name", () => {
    const section = [
      "- ディスパッチャ (Dispatcher): 振り分ける",
      "  - 事前判定: 入れ子は使わない",
      "- リクエストハンドラ: 処理する",
      "```mermaid",
      "flowchart TD",
      '    D["ディスパッチャ"] --> H["リクエストハンドラ (種別ごと)"]',
      '    H --> I["内部セッション"]',
      '    H --> C["接続"]',
      "```",
      "### ディスパッチャ",
      "- 事後判定: 小節の項目は使わない",
    ];
    const diagram = componentDiagram(section, modules);
    expect(diagram.mermaid).toContain('D["ディスパッチャ"]');
    expect(diagram.nodes).toEqual([
      { id: "D", label: "ディスパッチャ", kind: "node", description: ["振り分ける"] },
      { id: "H", label: "リクエストハンドラ (種別ごと)", kind: "node", description: ["処理する"] },
      { id: "I", label: "内部セッション", kind: "node", description: ["実行する"] },
      { id: "C", label: "接続", kind: "node", description: [] },
    ]);
  });

  it("lists the items as nodes without relations when the section has no mermaid", () => {
    const diagram = componentDiagram(["- 字句解析器 (lexer): 切り出す", "- AST: 表す"], modules);
    expect(diagram).toEqual({
      nodes: [
        { id: "item0", label: "字句解析器 (lexer)", kind: "node", description: ["切り出す"] },
        { id: "item1", label: "AST", kind: "node", description: ["表す"] },
      ],
    });
  });
});
