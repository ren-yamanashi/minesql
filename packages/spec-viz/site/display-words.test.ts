import { describe, expect, it } from "vite-plus/test";
import { applyEdits, comparisonRange, shownText, shownTitle, textEdits } from "./display-words.ts";

const trimmed = (text: string) => applyEdits(text, textEdits(text, true));

describe("comparisonRange", () => {
  it("finds the last parenthesis that starts with MySQL, with the space before it", () => {
    // GIVEN
    const text =
      "MRR のバッファの大きさ (MySQL の `read_rnd_buffer_size`) は、設定ファイルの値で持つ (MySQL はシステム変数)";

    // WHEN
    const result = comparisonRange(text);

    // THEN
    expect(result && text.slice(result.start, result.end)).toBe(" (MySQL はシステム変数)");
  });

  it("finds the outer of two such parentheses one inside the other, and none in a code span or unclosed", () => {
    // WHEN
    const result = ["a (MySQL は b (MySQL 8.0 から)) c", "a `(MySQL は b)` c", "a (MySQL は b", "a (InnoDB は b)"].map(
      (text) => {
        const range = comparisonRange(text);
        return range && text.slice(range.start, range.end);
      },
    );

    // THEN
    expect(result).toEqual([" (MySQL は b (MySQL 8.0 から))", undefined, undefined, undefined]);
  });

  it("takes the spaces after a parenthesis that starts the text", () => {
    // WHEN
    const result = comparisonRange("(MySQL は b)  c");

    // THEN
    expect(result).toEqual({ start: 0, end: 13 });
  });

  it("takes the spaces after a parenthesis between two full-width characters, and keeps them next to a half-width one", () => {
    // WHEN
    const result = ["ユーザー (MySQL は b) にし", "ユーザー (MySQL は b) `x`", "a (MySQL は b) にし"].map((text) =>
      applyEdits(text, textEdits(text, true)),
    );

    // THEN
    expect(result).toEqual(["ユーザーにし", "ユーザー `x`", "a にし"]);
  });
});

describe("textEdits", () => {
  it("leaves out the comparison of a trimmed text and keeps the parentheses after it", () => {
    // WHEN
    const result = [
      "ページサイズは 16 KB で固定 (MySQL は初期化時に 4 KB〜64 KB から選べる)",
      "値はサーバーの設定ファイルで持つ (MySQL はシステム変数) (SDR-0036)",
      "既定は 8 (MySQL は 4)、上限は 64",
    ].map(trimmed);

    // THEN
    expect(result).toEqual([
      "ページサイズは 16 KB で固定",
      "値はサーバーの設定ファイルで持つ (SDR-0036)",
      "既定は 8、上限は 64",
    ]);
  });

  it("writes the site's title words wherever the text has them, trimmed or not, and keeps a text that is not trimmed", () => {
    // WHEN
    const result = [
      applyEdits("MySQL での仕様 (証明書と秘密鍵)", textEdits("MySQL での仕様 (証明書と秘密鍵)", false)),
      trimmed("MineSQL 特有の仕様 (MySQL にはない)"),
      applyEdits("固定 (MySQL は可変)", textEdits("固定 (MySQL は可変)", false)),
      shownTitle("決まった位置の規則 (MineSQL 特有の仕様)"),
    ];

    // THEN
    expect(result).toEqual([
      "MySQL の仕様 (証明書と秘密鍵)",
      "MineSQL の仕様",
      "固定 (MySQL は可変)",
      "決まった位置の規則 (MineSQL の仕様)",
    ]);
  });

  it("leaves out the title words inside the comparison it leaves out", () => {
    // WHEN
    const result = trimmed("固定 (MySQL での仕様と違う)");

    // THEN
    expect(result).toBe("固定");
  });
});

describe("shownText", () => {
  it("writes the text with the edits the display gives", () => {
    // GIVEN
    const display = (text: string) => textEdits(text, text.startsWith("固定"));

    // WHEN
    const result = ["固定 (MySQL は可変)", "可変 (MySQL は固定)", "MySQL での仕様"].map((text) =>
      shownText(display, text),
    );

    // THEN
    expect(result).toEqual(["固定", "可変 (MySQL は固定)", "MySQL の仕様"]);
  });
});
