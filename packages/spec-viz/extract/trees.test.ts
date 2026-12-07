import { describe, expect, it } from "vite-plus/test";
import { readTree, type TreeNode } from "./trees.ts";

/** The tree as `label [tags] (edge) faded` lines, indented by depth. */
function outline(nodes: TreeNode[], depth = 0): string[] {
  return nodes.flatMap((node) => [
    [
      "  ".repeat(depth) + node.lines.join(" / "),
      node.tags.length > 0 ? `[${node.tags.join(", ")}]` : "",
      node.edge === undefined ? "" : `(${node.edge})`,
      node.faded ? "faded" : "",
    ]
      .filter(Boolean)
      .join(" "),
    ...outline(node.children, depth + 1),
  ]);
}

describe("readTree", () => {
  it("reads the nodes from the top down, with the labels of the lines, the line breaks and the character references", async () => {
    // GIVEN: input(string)
    const source = [
      "flowchart TD",
      '    type["message_type = 12<br/>(SQL_STMT_EXECUTE)"]',
      '    payload["StmtExecute"]',
      '    stmt["stmt = &quot;SELECT * FROM t&quot;"]',
      '    type -- "ペイロード全体の型を決める" --> payload',
      "    payload --> stmt",
    ].join("\n");

    // WHEN
    const result = outline(await readTree(source));

    // THEN
    expect(result).toEqual([
      "message_type = 12 / (SQL_STMT_EXECUTE)",
      "  StmtExecute (ペイロード全体の型を決める)",
      '    stmt = "SELECT * FROM t"',
    ]);
  });

  it("reads a node without a parent as a root of its own, in the order the nodes are written", async () => {
    // GIVEN: input(string)
    const source = [
      "flowchart TD",
      '    tls["tls の値: Any (SCALAR)"] --> tlsv["単一の bool 値"]',
      '    mech["authentication.mechanisms の値: Any (ARRAY)"] --> mechv["文字列のリスト"]',
      '    alone["キーのない値"]',
    ].join("\n");

    // WHEN
    const result = outline(await readTree(source));

    // THEN
    expect(result).toEqual([
      "tls の値: Any (SCALAR)",
      "  単一の bool 値",
      "authentication.mechanisms の値: Any (ARRAY)",
      "  文字列のリスト",
      "キーのない値",
    ]);
  });

  it("puts the children in the order of the lines to them, and fades a node a dotted line reaches and those below it", async () => {
    // GIVEN: input(string)
    const source = [
      "flowchart TD",
      '    IT["イテレータ"] --> J2["結合"]',
      '    J2 --> J1["左の子"]',
      '    J2 --> T3["内部表"]',
      '    IT -.-> NO["MineSQL は持たない"]',
      '    NO --- N1["集約"]',
      '    IT --- W["行を変えるイテレータ"]',
    ].join("\n");

    // WHEN
    const result = outline(await readTree(source));

    // THEN
    expect(result).toEqual([
      "イテレータ",
      "  結合",
      "    左の子",
      "    内部表",
      "  MineSQL は持たない faded",
      "    集約 faded",
      "  行を変えるイテレータ",
    ]);
  });

  it("puts the tags on the nodes they are keyed by", async () => {
    // GIVEN: input(string)
    const source = [
      "flowchart TD",
      '    plus["演算子: `+`"] --> a["カラム参照: `a`"]',
      '    plus --> one["リテラル: `1`"]',
    ].join("\n");
    const tags = {
      a: ["名前解決コンテキストから自分のテーブルとカラムの位置を決めて型を得る", "解決済み"],
      one: ["解決済み"],
    };

    // WHEN
    const result = outline(await readTree(source, tags));

    // THEN
    expect(result).toEqual([
      "演算子: `+`",
      "  カラム参照: `a` [名前解決コンテキストから自分のテーブルとカラムの位置を決めて型を得る, 解決済み]",
      "  リテラル: `1` [解決済み]",
    ]);
  });

  it.each([
    ["a flowchart from the left", "flowchart LR\n  a --> b", "a tree is drawn from the top down (flowchart TD)"],
    ["a subgraph", "flowchart TD\n  subgraph s\n    a --> b\n  end", "a tree has no subgraphs"],
    ["a node of another shape", "flowchart TD\n  a --> b{b}", 'b: a node is a box (["…"])'],
    ["a styled node", "flowchart TD\n  a --> b\n  style b fill:#fff", "b: a node has no style"],
    ["a thick line", "flowchart TD\n  a ==> b", "a - b: a line is -->, ---, -.-> or -.-"],
    ["a line with two heads", "flowchart TD\n  a <--> b", "a - b: a line is -->, ---, -.-> or -.-"],
    ["a node with two parents", "flowchart TD\n  a --> c\n  b --> c", "c: more than one parent"],
    ["a cycle", "flowchart TD\n  a --> b\n  b --> a", "a: in a cycle"],
    ["mermaid's character reference", 'flowchart TD\n  a["#quot;x#quot;"]', "write a character reference as &name;"],
  ])("throws for %s", async (_, source, expected) => {
    // WHEN
    const result = readTree(source);

    // THEN
    await expect(result).rejects.toThrow(expected);
  });

  it("throws for tags of a node the flowchart does not have", async () => {
    // WHEN
    const result = readTree("flowchart TD\n  a --> b", { c: ["札"] });

    // THEN
    await expect(result).rejects.toThrow("tags c: not a node");
  });
});
