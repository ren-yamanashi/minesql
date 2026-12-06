import { readFileSync } from "node:fs";
import { join } from "node:path";
import { describe, expect, it } from "vite-plus/test";
import { textsDir } from "../plugins/texts-files.ts";
import { parseUiTexts, type UiTexts } from "./ui-texts.ts";

describe("parseUiTexts", () => {
  it("群ごとに、キーと文言の対応として読む", () => {
    // GIVEN: input(string)
    const yaml: string = ["scheme:", "  dark: 暗い配色", "  light: 明るい配色"].join("\n");

    // GIVEN: output(UiTexts)
    const expected: UiTexts = { scheme: { dark: "暗い配色", light: "明るい配色" } };

    // WHEN
    const result = parseUiTexts(yaml, "test.yaml");

    // THEN
    expect(result).toEqual(expected);
  });

  it("キーが足りないとき、足りないキーを挙げて例外を投げる", () => {
    // GIVEN
    const yaml = ["scheme:", "  dark: 暗い配色"].join("\n");

    // WHEN
    const parse = () => parseUiTexts(yaml, "test.yaml");

    // THEN
    expect(parse).toThrow("test.yaml scheme: no text for light");
  });

  it("知らない群やキーがあるとき、それを挙げて例外を投げる", () => {
    // GIVEN
    const yaml = ["scheme:", "  dark: 暗い配色", "  light: 明るい配色", "  sepia: セピア", "colors: {}"].join("\n");

    // WHEN
    const parse = () => parseUiTexts(yaml, "test.yaml");

    // THEN
    expect(parse).toThrow("test.yaml: unknown group colors\ntest.yaml scheme: unknown key sepia");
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
