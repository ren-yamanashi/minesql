import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vite-plus/test";
import { models, REDO } from "../../model/model";
import { linesOf } from "../questions/rule-lines";
import { places } from "../redo-questions/places";
import { ruleGroups } from "./rule-groups";
import { RuleList } from "./rule-list";

const textOf = (layout: string): string =>
  renderToStaticMarkup(<RuleList layout={layout} />).replaceAll(/<[^>]*>/g, "");

describe("RuleList", () => {
  it.each(Object.entries(ruleGroups))("%s の段は、モデルにある規則だけを名指す", (layout, groups) => {
    // WHEN
    const lines = (groups ?? [])
      .flatMap(({ rules }) => rules)
      .map(({ id, part }) => {
        const rule = places.rules.ruleOf(id);
        // A decision table has no lines
        return rule === undefined ? 0 : rule.shape === "decision-table" ? 1 : linesOf(rule, part).length;
      });

    // THEN
    expect(lines).not.toContain(0);
    expect(models[REDO].layouts).toHaveProperty([layout]);
  });

  it("可変長の整数の、バイトの並びと数値の例を出す", () => {
    // WHEN
    const text = textOf("record-head");

    // THEN
    expect(text).toContain("バイトの並び: ビッグエンディアン");
    expect(text).toContain("300 (0x12C) → 2 バイトの形で、0x812C を 0x81、0x2C の順に書く");
    expect(text).toContain("下位 10 ビットの 0x3F0 に 0xF800 を OR する");
    expect(text).toContain("0xFB、0xF0 の順に書く");
  });

  it("型の一覧を、列の見出しを 1 回だけ書いた表で出し、注記も出す", () => {
    // WHEN
    const text = textOf("record-head");

    // THEN
    expect(text.split("先頭の後ろに続く中身 (括弧はバイト数)")).toHaveLength(2);
    expect(text).toContain("末尾のレコードのコピー71インデックスの情報、続く長さ (4)、短い挿入の中身の並び");
    expect(text).toContain("undo ページの初期化と undo ログヘッダーの作成・再利用の手順は undo ログに書く");
  });

  it("図の無い配置の、欄の順と書き方を文で出す", () => {
    // WHEN
    const text = textOf("record-head");

    // THEN
    expect(text).toContain("動的メタデータの型の先頭 → 型、テーブル ID、メタデータのバージョンの順に並ぶ");
    expect(text).toContain("メタデータのバージョン: 64 ビットの値で、0xFF で区切る形で書く");
  });

  it("規則の要らない段には、何も出さない", () => {
    // WHEN
    const text = textOf("checkpoint-block");

    // THEN
    expect(text).toBe("");
  });
});
