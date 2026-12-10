import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { type RelationSpec, relationSpec } from "../extract/relation-spec.ts";
import type { BlockSource } from "./relation-blocks.ts";
import type { RelationTexts } from "./relation-texts.ts";

const fence = (source: string) => ["```mermaid", source, "```"].join("\n");

/** The documents of a small relation's directory, for the tests of its page: every kind of part the page draws. */
export const relationDocuments: Record<string, string> = {
  "001_protocol/README.md": [
    "# P",
    "",
    "## 仕様",
    "",
    "1. [概要](./x.md)",
    "2. [流れ](./flow.md)",
    "",
    "## 読み方",
    "",
    "- 番号の順に読む",
    "",
  ].join("\n"),
  "001_protocol/x.md": [
    "# X",
    "## 主な特徴",
    "- 速い",
    "## 違い",
    "前置き",
    "### 解釈",
    "- a",
    "### 通知",
    "- b",
    "## 層",
    "- 層の説明",
    fence("flowchart LR\n    a --> b"),
    "## フレーム",
    "フレームの欄は次のとおり",
    "",
    "| 欄 | オフセット | 大きさ | 意味 |",
    "| --- | --- | --- | --- |",
    "| `length` | 0 | 4 | 長さ |",
    "| `type` | 4 | 1 | 種別 |",
    "",
    "- TCP",
    "### 例",
    "```txt\nlength = 1\n```",
    "### 型",
    "- 型の説明",
    fence("classDiagram\n    class Any"),
    "## 概要",
    "- [型の定義](https://example.com/proto)",
    "## 参考資料",
    "- [資料](https://example.com)",
    "",
  ].join("\n"),
  "001_protocol/flow.md": [
    "# F",
    "## 全体像",
    "流れ",
    "",
    fence(
      [
        "sequenceDiagram",
        "    participant C as クライアント",
        "    participant S as サーバー",
        "    C->>S: 接続",
        "    Note over C,S: 1. 接続 (accept)",
        "    S-->>C: 応答",
        "    Note over C,S: 2. 実行",
      ].join("\n"),
    ),
    "### 1. 接続",
    "- つなぐ",
    "### 2. 実行",
    "- 送る",
    "",
    "| 名前 | 値 |",
    "| --- | --- |",
    "| tls | bool |",
    "",
    "- 圧縮なし",
    "## SQL",
    fence("sequenceDiagram\n    C->>S: 実行 (StmtExecute)\n    S-->>C: 行 (Row)"),
    "### 行の値",
    "- [規則](#規則) を見る",
    "## 規則",
    "- 規則の説明",
    "## 参考資料",
    "- 資料",
    "",
  ].join("\n"),
  "001_protocol/reference/spec.md": ["# S", "## エラー", fence("classDiagram\n    class Error"), ""].join("\n"),
};

/** The specification of the documents, read as the build reads it. */
export async function relationFixture(documents = relationDocuments): Promise<RelationSpec> {
  const root = mkdtempSync(join(tmpdir(), "relation-page-"));
  for (const [path, markdown] of Object.entries(documents)) {
    mkdirSync(join(root, path, ".."), { recursive: true });
    writeFileSync(join(root, path), markdown);
  }
  return relationSpec(root, "001_protocol");
}

/** What the blocks of the sections of the specification's shown documents are made from, none shown elsewhere. */
export function relationBlockSource(spec: RelationSpec, own: Partial<BlockSource> = {}): BlockSource {
  return {
    documents: new Map(spec.shown.map((document) => [document.document, document])),
    sections: new Map(spec.shown.flatMap((document) => document.sections).map((section) => [section.id, section])),
    sequences: new Map(),
    elsewhere: new Set(),
    ...own,
  };
}

const x = "001_protocol/x.md";
const flow = "001_protocol/flow.md";

/** Texts that match the documents. */
export const relationTexts: RelationTexts = {
  relation: "client <-> server.conn",
  purpose: "言葉",
  why: {
    heading: "なぜ",
    features: `${x}#主な特徴`,
    comparison: {
      section: `${x}#違い`,
      columns: ["違い", "前", "今"],
      rows: { 解釈: ["手で読む", "種別で読む"], 通知: ["送れない", "送れる"] },
    },
  },
  journey: {
    heading: "どこ",
    map: "全体像の線",
    rest: { element: "server.dispatcher", title: "その先" },
    layers: { section: `${x}#層` },
  },
  inside: {
    heading: "中",
    flow: {
      heading: "主な流れ",
      hint: "再生する",
      section: `${flow}#全体像`,
      steps: { "1. 接続": "つなぐ段階", "2. 実行": "送る段階" },
    },
    frame: { heading: "フレームの形", section: `${x}#フレーム`, beside: `${x}#例` },
  },
  details: {
    heading: "細部",
    sections: [
      { section: `${flow}#SQL`, messages: { Row: `${flow}#行の値` } },
      { section: `${flow}#規則` },
      { section: `${x}#型` },
    ],
    classes: { heading: "構造", hint: "そのまま", titles: { "001_protocol/reference/spec.md#エラー": "エラー" } },
    notes: { section: `${x}#概要`, heading: "補足" },
  },
  sequences: { [`${flow}#全体像`]: "接続の一生", [`${flow}#SQL`]: "SQL" },
  unshown: { "001_protocol/README.md#読み方": "読む順" },
};
