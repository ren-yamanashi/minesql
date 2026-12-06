import { describe, expect, it } from "vite-plus/test";
import { parseRelationTexts } from "./relation-texts.ts";

describe("parseRelationTexts", () => {
  it("関連の ID、ページの説明、2 つの節の見出しと説明と図の題名を読み、値のない題名を空にする", () => {
    // GIVEN: input(string)
    const yaml: string = [
      "relation: client <-> server.conn",
      "hint: 線の仕様",
      "sequences:",
      "  heading: メッセージの順",
      "  hint: 再生する",
      "  titles:",
      "    a.md#全体像: 全体像",
      "classes:",
      "  heading: メッセージの構造",
      "  hint: そのまま描く",
      "  titles:",
      "    b.md#Row:",
    ].join("\n");

    // WHEN
    const result = parseRelationTexts(yaml, "protocol.yaml");

    // THEN
    expect(result).toEqual({
      relation: "client <-> server.conn",
      hint: "線の仕様",
      sequences: { heading: "メッセージの順", hint: "再生する", titles: { "a.md#全体像": "全体像" } },
      classes: { heading: "メッセージの構造", hint: "そのまま描く", titles: { "b.md#Row": "" } },
    });
  });

  it.each([
    [
      "知らないキー",
      "relation: a\nhint: b\nsequences: {heading: c, hint: d}\nclasses: {heading: e, hint: f}\nflows: {}",
      "unknown keys flows",
    ],
    [
      "節の見出しがない",
      "relation: a\nhint: b\nsequences: {hint: d}\nclasses: {heading: e, hint: f}",
      "sequences heading: not a string",
    ],
    [
      "関連の ID がない",
      "hint: b\nsequences: {heading: c, hint: d}\nclasses: {heading: e, hint: f}",
      "relation: not a string",
    ],
  ])("%s YAML を読まずに失敗する", (_, yaml, message) => {
    // WHEN
    const result = () => parseRelationTexts(yaml, "protocol.yaml");

    // THEN
    expect(result).toThrow(message);
  });
});
