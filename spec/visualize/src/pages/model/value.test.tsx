import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vite-plus/test";
import { Value } from "./value";

/** The names of the fields as the reader sees them, the word of the model in brackets where a name in Japanese is before it. */
const namesIn = (markup: string): string[] =>
  [...markup.matchAll(/<dt>(.*?)<\/dt>/g)].map(([, name]) => name.replace(/ <code[^>]*>(.*?)<\/code>/, " [$1]"));

const valuesIn = (markup: string): string[] =>
  [...markup.matchAll(/<span>(.*?)<\/span>/g)].map(([, value]) => value.replace(/ <code[^>]*>(.*?)<\/code>/, " [$1]"));

describe("Value", () => {
  it("names a field in Japanese, with the word of the model after the name", () => {
    // GIVEN
    const item = { of: "btree.node", statement: "ノードは半分以上埋まっている", on: "削除の後" };

    // WHEN
    const markup = renderToStaticMarkup(<Value value={item} />);

    // THEN
    expect(namesIn(markup)).toEqual(["属する構成要素 [of]", "文 [statement]", "場面 [on]"]);
    expect(valuesIn(markup)).toEqual(["btree.node", "ノードは半分以上埋まっている", "削除の後"]);
  });

  it("names a word that the schema lists for a field, and leaves a sentence and an id as they are", () => {
    // GIVEN
    const item = { shape: "reaction", does: true, when: "ページが満杯", latches: [{ action: "acquire", mode: "X" }] };

    // WHEN
    const markup = renderToStaticMarkup(<Value value={item} />);

    // THEN
    expect(valuesIn(markup)).toEqual(["反応 [reaction]", "はい [true]", "ページが満杯", "取る [acquire]", "X"]);
  });

  it("names a field by what the field that holds it is about", () => {
    // GIVEN
    const item = { on: "挿入", mode: "optimistic", latches: [{ on: "リーフノード", mode: "X" }], fields: [{ at: 4 }] };

    // WHEN
    const markup = renderToStaticMarkup(<Value value={item} />);

    // THEN
    expect(namesIn(markup)).toEqual([
      "場面 [on]",
      "モード [mode]",
      "ラッチの操作 [latches]",
      "対象 [on]",
      "種類 [mode]",
      "欄 [fields]",
      "位置 [at]",
    ]);
  });

  it("leaves the names that the model gives the parts of a field, and names the fields below them", () => {
    // GIVEN: a step and a kind whose names are also names of fields of the schema
    const item = {
      steps: { next: { kind: "decision", question: "満杯か", yes: "split" } },
      kinds: { name: { summary: "名前を持つ", values: ["a"] } },
    };

    // WHEN
    const markup = renderToStaticMarkup(<Value value={item} />);

    // THEN
    expect(namesIn(markup)).toEqual([
      "ステップ [steps]",
      "next",
      "種類 [kind]",
      "問い [question]",
      "はいの先 [yes]",
      "種類 [kinds]",
      "name",
      "概要 [summary]",
      "取りうる値 [values]",
    ]);
    expect(valuesIn(markup)).toEqual(["分岐 [decision]", "満杯か", "split", "名前を持つ", "a"]);
  });

  it("names the fields of the steps of an example, which are a list and have no names of their own", () => {
    // GIVEN
    const item = {
      examples: [{ given: "16 KB のページ", steps: ["半分を求める", { expression: "16 / 2", equals: 8 }] }],
    };

    // WHEN
    const markup = renderToStaticMarkup(<Value value={item} />);

    // THEN
    expect(namesIn(markup)).toEqual([
      "例 [examples]",
      "前提 [given]",
      "計算 [steps]",
      "式 [expression]",
      "式の値 [equals]",
    ]);
  });

  it("leaves out the links and the source, which the page shows elsewhere", () => {
    // GIVEN
    const item = { text: "探す", links: [{ to: "rules.one" }], source: { section: "検索", lines: [1] } };

    // WHEN
    const markup = renderToStaticMarkup(<Value value={item} />);

    // THEN
    expect(namesIn(markup)).toEqual(["文 [text]"]);
  });
});
