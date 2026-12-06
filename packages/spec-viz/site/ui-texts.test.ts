import { readFileSync } from "node:fs";
import { join } from "node:path";
import { describe, expect, it } from "vite-plus/test";
import { textsDir } from "../plugins/texts-files.ts";
import { fill, parseUiTexts } from "./ui-texts.ts";

describe("parseUiTexts", () => {
  it("群とキーが足りないとき、知らないとき、どれも並べて失敗する", () => {
    // GIVEN: input(string)
    const yaml = ["playback:", "  play: 再生", "  jump: 跳ぶ", "extra:", "  a: b"].join("\n");

    // WHEN
    const result = () => parseUiTexts(yaml, "ui.yaml");

    // THEN
    expect(result).toThrow("ui.yaml: unknown group extra");
    expect(result).toThrow("ui.yaml playback: no text for pause");
    expect(result).toThrow("ui.yaml playback: unknown key jump");
    expect(result).toThrow("ui.yaml flows: no text for heading");
    expect(result).toThrow("ui.yaml scheme: no text for dark");
  });

  it("サイトの文言のファイルを読める", () => {
    // GIVEN
    const yaml = readFileSync(join(textsDir, "ui", "controls.yaml"), "utf8");

    // WHEN
    const result = parseUiTexts(yaml, "ui/controls.yaml");

    // THEN
    expect(Object.keys(result.scheme)).toEqual(["dark", "light"]);
  });
});

describe("fill", () => {
  it("{name} を値に置き換え、値のない名前はそのまま残す", () => {
    // WHEN
    const result = fill("{n} 番目の{what}と{rest}", { n: 3, what: "メッセージ" });

    // THEN
    expect(result).toBe("3 番目のメッセージと{rest}");
  });
});
