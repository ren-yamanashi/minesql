import { describe, expect, it } from "vite-plus/test";
import type { PageTexts } from "./texts.ts";
import { parseTexts, printTexts } from "./texts-yaml.ts";

describe("printTexts", () => {
  it("読み直すと同じ文言になる YAML を書く", () => {
    // GIVEN: input(PageTexts)
    const texts: PageTexts = {
      elements: { "server.session": "実行する。\nまた、`状態` を保持する", client: "" },
      relations: { "client -> server.conn": "メッセージ (X Protocol)", "server.s -> server.c (2)": "NO: 失敗" },
    };

    // WHEN
    const result = parseTexts(printTexts(texts), "test.yaml");

    // THEN
    expect(result).toEqual(texts);
  });
});

describe("parseTexts", () => {
  it("値のないキーを空の文言として読む", () => {
    // GIVEN: input(string)
    const yaml: string = ["elements:", "  server:", "relations:", "  a -> b: 読む"].join("\n");

    // GIVEN: output(PageTexts)
    const expected: PageTexts = { elements: { server: "" }, relations: { "a -> b": "読む" } };

    // WHEN
    const result = parseTexts(yaml, "test.yaml");

    // THEN
    expect(result).toEqual(expected);
  });

  it("文字列でない文言があれば例外を投げる", () => {
    // GIVEN: input(string)
    const yaml: string = ["elements:", "  server:", "    - a"].join("\n");

    // WHEN
    // THEN
    expect(() => parseTexts(yaml, "test.yaml")).toThrow("test.yaml elements: the text of server is not a string");
  });

  it("elements と relations のほかのキーがあれば例外を投げる", () => {
    // WHEN
    // THEN
    expect(() => parseTexts("edges: {}", "test.yaml")).toThrow("test.yaml: unknown keys edges");
  });

  it("全体が対応づけでなければ例外を投げる", () => {
    // WHEN
    // THEN
    expect(() => parseTexts("- a", "test.yaml")).toThrow("test.yaml: not a mapping");
  });
});
