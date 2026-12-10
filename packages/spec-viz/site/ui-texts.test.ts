import { readFileSync } from "node:fs";
import { join } from "node:path";
import { describe, expect, it } from "vite-plus/test";
import { textsDir } from "../plugins/texts-files.ts";
import { fill, parseUiTexts } from "./ui-texts.ts";

describe("parseUiTexts", () => {
  it("fails listing every missing and unknown group and key", () => {
    // GIVEN: input(string)
    const yaml = ["playback:", "  play: Play", "  jump: Jump", "extra:", "  a: b"].join("\n");

    // WHEN
    const result = () => parseUiTexts(yaml, "ui.yaml");

    // THEN
    expect(result).toThrow("ui.yaml: unknown group extra");
    expect(result).toThrow("ui.yaml playback: no text for pause");
    expect(result).toThrow("ui.yaml playback: unknown key jump");
    expect(result).toThrow("ui.yaml flows: no text for heading");
    expect(result).toThrow("ui.yaml scheme: no text for dark");
    expect(result).toThrow("ui.yaml sidebar: no text for open");
  });

  it("reads the file of the site's words", () => {
    // GIVEN
    const yaml = readFileSync(join(textsDir, "ui", "controls.yaml"), "utf8");

    // WHEN
    const result = parseUiTexts(yaml, "ui/controls.yaml");

    // THEN
    expect(Object.keys(result.scheme)).toEqual(["dark", "light"]);
    expect(Object.keys(result.sidebar)).toEqual(["open", "close"]);
    expect(result.chrome.skip).toBe("Skip to the page");
    expect(Object.keys(result.announce)).toEqual(["vertex", "message", "note"]);
  });

  it("reads the words of a link to a drawing of another page with the drawing's title and the page's", () => {
    // GIVEN
    const yaml = readFileSync(join(textsDir, "ui", "controls.yaml"), "utf8");

    // WHEN
    const result = parseUiTexts(yaml, "ui/controls.yaml");

    // THEN
    expect(fill(result.chrome.lead, { drawing: "認証のメッセージ", title: "メッセージの欄" })).toBe(
      "Open 認証のメッセージ on the page of メッセージの欄 ▸",
    );
  });
});

describe("fill", () => {
  it("replaces each {name} with its value and leaves a name without a value as it is", () => {
    // WHEN
    const result = fill("{n} 番目の{what}と{rest}", { n: 3, what: "メッセージ" });

    // THEN
    expect(result).toBe("3 番目のメッセージと{rest}");
  });
});
