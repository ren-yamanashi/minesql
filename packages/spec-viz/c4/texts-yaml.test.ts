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
  it("表の文言を、名前、欄の意味、開く表として読む", () => {
    // GIVEN: input(string)
    const yaml: string = [
      "elements: {}",
      "relations: {}",
      "layouts:",
      "  a.md#1:",
      "    title: ページの配置",
      "    fields:",
      "      ヘッダー: 共通のヘッダー",
      "      本体:",
      "    opens:",
      "      ヘッダー: b.md#1",
    ].join("\n");

    // GIVEN: output(PageTexts)
    const expected: PageTexts = {
      elements: {},
      relations: {},
      layouts: {
        "a.md#1": {
          title: "ページの配置",
          fields: { ヘッダー: "共通のヘッダー", 本体: "" },
          opens: { ヘッダー: "b.md#1" },
        },
      },
    };

    // WHEN
    const result = parseTexts(yaml, "test.yaml");

    // THEN
    expect(result).toEqual(expected);
  });

  it("描かない表を、表の ID と理由の対応づけとして読む", () => {
    // GIVEN: input(string)
    const yaml: string = ["elements: {}", "relations: {}", "undrawn:", "  a.md#2: 列が違うため"].join("\n");

    // GIVEN: output(PageTexts)
    const expected: PageTexts = { elements: {}, relations: {}, undrawn: { "a.md#2": "列が違うため" } };

    // WHEN
    const result = parseTexts(yaml, "test.yaml");

    // THEN
    expect(result).toEqual(expected);
  });

  it("処理の流れの図の題名を、図の ID と題名の対応づけとして読み、値のない題名を空にする", () => {
    // GIVEN: input(string)
    const yaml: string = [
      "elements: {}",
      "relations: {}",
      "flows:",
      "  a.md#検索: 検索",
      '  a.md#処理の流れ: ""',
      "  b.md#処理の流れ:",
    ].join("\n");

    // GIVEN: output(PageTexts)
    const expected: PageTexts = {
      elements: {},
      relations: {},
      flows: { "a.md#検索": "検索", "a.md#処理の流れ": "", "b.md#処理の流れ": "" },
    };

    // WHEN
    const result = parseTexts(yaml, "test.yaml");

    // THEN
    expect(result).toEqual(expected);
  });

  it("flows が対応づけでなければ例外を投げる", () => {
    // WHEN
    // THEN
    expect(() => parseTexts("flows: x", "test.yaml")).toThrow("test.yaml flows: not a mapping");
  });

  it("シーケンス図の題名を、図の ID と題名の対応づけとして読む", () => {
    // GIVEN: input(string)
    const yaml: string = [
      "elements: {}",
      "relations: {}",
      "sequences:",
      "  a.md#コミット: コミット",
      "  a.md#処理の流れ:",
    ].join("\n");

    // GIVEN: output(PageTexts)
    const expected: PageTexts = {
      elements: {},
      relations: {},
      sequences: { "a.md#コミット": "コミット", "a.md#処理の流れ": "" },
    };

    // WHEN
    const result = parseTexts(yaml, "test.yaml");

    // THEN
    expect(result).toEqual(expected);
  });

  it("sequences が対応づけでなければ例外を投げる", () => {
    // WHEN
    // THEN
    expect(() => parseTexts("sequences: x", "test.yaml")).toThrow("test.yaml sequences: not a mapping");
  });

  it("名前が文字列でない表があれば例外を投げる", () => {
    // GIVEN: input(string)
    const yaml: string = ["layouts:", "  a.md#1:", "    fields: {}"].join("\n");

    // WHEN
    // THEN
    expect(() => parseTexts(yaml, "test.yaml")).toThrow("test.yaml layouts: the title of a.md#1 is not a string");
  });

  it("layouts が対応づけでなければ例外を投げる", () => {
    // WHEN
    // THEN
    expect(() => parseTexts("layouts: x", "test.yaml")).toThrow("test.yaml layouts: not a mapping");
  });

  it("表の文言が対応づけでなければ例外を投げる", () => {
    // WHEN
    // THEN
    expect(() => parseTexts("layouts:\n  a.md#1: x", "test.yaml")).toThrow(
      "test.yaml layouts: a.md#1 is not a mapping",
    );
  });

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

  it("elements、relations、layouts、undrawn、flows、sequences のほかのキーがあれば例外を投げる", () => {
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
