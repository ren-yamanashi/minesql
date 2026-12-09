import { describe, expect, it } from "vite-plus/test";
import type { Rewording } from "../c4/texts-yaml-coverage.ts";
import {
  applyEdits,
  comparisonRange,
  rewordedEdits,
  rewordingErrors,
  shownText,
  shownTitle,
  textEdits,
} from "./display-words.ts";

const trimmed = (text: string) => applyEdits(text, textEdits(text, true));
const reworded = (text: string, rewordings: Rewording[]) => applyEdits(text, rewordedEdits(text, rewordings));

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

describe("rewordedEdits", () => {
  it("leaves out the words with the spaces before them, and writes the words given in place of others", () => {
    // WHEN
    const result = [
      reworded("既定は MySQL と同じ 256 KiB", [{ words: "MySQL と同じ" }]),
      reworded("MySQL と同じく、ディクショナリテーブルの並びの順に番号を振る", [{ words: "MySQL と同じく、" }]),
      reworded("MineSQL がサーバー自身のテーブルを置くスキーマで、MySQL の mysql スキーマに相当する", [
        { words: "で、MySQL の mysql スキーマに相当する" },
      ]),
      reworded("MineSQL も字句解析器ではエラーを起こさず", [{ words: "MineSQL も", with: "MineSQL は" }]),
    ];

    // THEN
    expect(result).toEqual([
      "既定は 256 KiB",
      "ディクショナリテーブルの並びの順に番号を振る",
      "MineSQL がサーバー自身のテーブルを置くスキーマ",
      "MineSQL は字句解析器ではエラーを起こさず",
    ]);
  });

  it("takes the spaces after the words between two full-width characters, and makes several rewordings of one text", () => {
    // WHEN
    const result = [
      reworded("情報は MySQL と同じ テーブルに持つ", [{ words: "MySQL と同じ" }]),
      reworded("値で持ち、既定は MySQL と同じ on (MySQL はシステム変数)", [
        { words: "MySQL と同じ" },
        { words: "(MySQL はシステム変数)" },
      ]),
      reworded("あ 甲 乙 う", [{ words: "乙" }, { words: "甲" }]),
    ];

    // THEN
    expect(result).toEqual(["情報はテーブルに持つ", "値で持ち、既定は on", "あう"]);
  });

  it("leaves out a code span whole, and writes the site's title words only out of the words it rewords", () => {
    // WHEN
    const result = [
      reworded("MySQL の `sort_buffer_size` に当たり、既定は 256 KiB", [
        { words: "MySQL の `sort_buffer_size` に当たり、" },
      ]),
      reworded("MineSQL 特有の仕様: 既定は MySQL と同じ 8", [{ words: "MySQL と同じ" }]),
      reworded("既定は MySQL での仕様と同じ 8", [{ words: "MySQL での仕様と同じ" }]),
    ];

    // THEN
    expect(result).toEqual(["既定は 256 KiB", "MineSQL の仕様: 既定は 8", "既定は 8"]);
  });
});

describe("rewordingErrors", () => {
  it("lists the words the text has not once, those that start or end in a code span, and those that overlap", () => {
    // GIVEN
    const text = "既定は MySQL と同じ 8 で、上限は MySQL と同じ (`MySQL の値`)";

    // WHEN
    const result = rewordingErrors(text, [
      { words: "MySQL と同じ" },
      { words: "MySQL と違う" },
      { words: "MySQL の" },
      { words: "値`)" },
      { words: "既定は MySQL" },
      { words: "MySQL と同じ 8", with: "8" },
    ]);

    // THEN
    expect(result).toEqual([
      "has MySQL と同じ 2 times, not once",
      "has MySQL と違う 0 times, not once",
      "has MySQL の in a code span",
      "has 値`) in a code span",
      "has 既定は MySQL and MySQL と同じ 8 overlapping",
    ]);
  });

  it("finds nothing for words with a whole code span in them", () => {
    // WHEN
    const result = rewordingErrors("MySQL の `x` に当たり、既定は 8", [{ words: "MySQL の `x` に当たり、" }]);

    // THEN
    expect(result).toEqual([]);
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
