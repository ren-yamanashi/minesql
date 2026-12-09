import { describe, expect, it } from "vite-plus/test";
import { itemText, parseMarkdown } from "./markdown.ts";
import {
  documentStates,
  ownStateItem,
  type SectionList,
  sectionLists,
  type StateMeaning,
  stateMeanings,
} from "./states.ts";

const mermaid = (source: string) => ["```mermaid", source, "```", ""].join("\n");

describe("documentStates", () => {
  it("reads the state diagram of any section with its heading, its line, the meanings of its states and the lists of its section", async () => {
    // GIVEN: input(string)
    const source = "stateDiagram-v2\n    [*] --> a: 受け付け\n    a --> [*]";
    const markdown: string = [
      "# 文書",
      "",
      "## 状態遷移",
      "",
      "- 受付済み (`a`): 受け付けた後",
      "",
      mermaid(source),
      "## 次の節",
      "",
      "- 別の節 (`a`): 読まない",
    ].join("\n");

    // WHEN
    const result = await documentStates(markdown, "c.md");

    // THEN
    expect(result.unread).toEqual([]);
    expect(result.states).toMatchObject([
      {
        id: "c.md#状態遷移",
        heading: "状態遷移",
        at: 7,
        meanings: [{ state: "a", name: "受付済み", description: "受け付けた後", details: [] }],
        lists: [{ title: "受付済み (`a`): 受け付けた後", items: [] }],
      },
    ]);
    expect(result.states[0]?.diagram.transitions).toHaveLength(2);
  });

  it("reads neither flowcharts nor sequence diagrams, and returns a state diagram mermaid cannot read with the reason", async () => {
    // GIVEN: input(string)
    const markdown: string = [
      "## 処理の流れ",
      "",
      mermaid("flowchart TD\n    A --> B"),
      mermaid("sequenceDiagram\n    A->>B: x"),
      "## 状態",
      "",
      mermaid("stateDiagram-v2\n    [*] --> "),
    ].join("\n");

    // WHEN
    const result = await documentStates(markdown, "c.md");

    // THEN
    expect(result.states).toEqual([]);
    expect(result.unread.map((unread) => unread.id)).toEqual(["c.md#状態"]);
  });
});

describe("stateMeanings", () => {
  it("takes each state's name, description and nested items from the first item naming it, and gives two states named in one item the same description", () => {
    // GIVEN: input(string)
    const markdown: string = [
      "- 接続の状態",
      "  - 生成直後 (`invalid`): 作ってから",
      "  - 再生成後 (`again`): 作り直した後",
      "    - 認証を受け付ける",
      "  - 終了中 (`closing`) → 終了 (`closed`): 消える",
      "- セッションの状態",
      "  - 終了中 (`closing`): 読まない",
      "  - 認証中 (`authenticating`): 図にない",
    ].join("\n");

    // GIVEN: output(StateMeaning[])
    const expected: StateMeaning[] = [
      { state: "invalid", name: "生成直後", description: "作ってから", details: [] },
      { state: "again", name: "再生成後", description: "作り直した後", details: ["認証を受け付ける"] },
      { state: "closing", name: "終了中", description: "消える", details: [] },
      { state: "closed", name: "終了", description: "消える", details: [] },
    ];

    // WHEN
    const result = stateMeanings(parseMarkdown(markdown).children, ["invalid", "again", "closing", "closed"]);

    // THEN
    expect(result).toEqual(expected);
  });
});

describe("ownStateItem", () => {
  const markdown: string = [
    "- 接続の状態",
    "  - 生成直後 (`invalid`): 作ってから",
    "  - 終了中 (`closing`) → 終了 (`closed`): 消える",
    "- セッションの状態",
    "  - 認証中 (`authenticating`): 認証している",
    "  - 終了中 (`closing`): 閉じている",
  ].join("\n");

  it("finds the top-level item whose nested items name every state of the diagram and no other", () => {
    // WHEN
    const result = ownStateItem(parseMarkdown(markdown).children, ["authenticating", "closing"]);

    // THEN
    expect(result ? itemText(result) : undefined).toBe("セッションの状態");
  });

  it.each([
    [["invalid"], "each item names a state the diagram does not have"],
    [["authenticating", "closing", "ready"], "no item names every state of the diagram"],
  ])("finds none for %j: %s", (states) => {
    // WHEN
    const result = ownStateItem(parseMarkdown(markdown).children, states);

    // THEN
    expect(result).toBeUndefined();
  });
});

describe("sectionLists", () => {
  it("takes each top-level item of the lists with the items nested under it, and leaves out the text between the lists", () => {
    // GIVEN: input(string)
    const markdown: string = [
      "- 接続の状態",
      "  - 生成直後 (`invalid`): 作ってから",
      "    - 読まない深さ",
      "- 状態を動かす出来事",
      "  - クライアントからのメッセージ",
      "",
      "段落",
      "",
      "- 単独の項目",
    ].join("\n");

    // GIVEN: output(SectionList[])
    const expected: SectionList[] = [
      { title: "接続の状態", items: ["生成直後 (`invalid`): 作ってから"] },
      { title: "状態を動かす出来事", items: ["クライアントからのメッセージ"] },
      { title: "単独の項目", items: [] },
    ];

    // WHEN
    const result = sectionLists(parseMarkdown(markdown).children);

    // THEN
    expect(result).toEqual(expected);
  });
});
