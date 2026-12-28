import { describe, expect, it } from "vite-plus/test";
import { models } from "../../../model/model";
import type { Flow } from "./chart";
import { linesOf, MOST_WIDTH, widthOf } from "./lines";

const texts = Object.values(models).flatMap((model) =>
  Object.values(model.flows as unknown as Record<string, Flow>).flatMap(({ steps }) =>
    Object.values(steps).map(({ question, text }) => question ?? text ?? ""),
  ),
);

describe("linesOf", () => {
  it("keeps a text that is no wider than a line as it is", () => {
    // GIVEN
    const text = "レコードが入るか";

    // WHEN
    const lines = linesOf(text);

    // THEN
    expect(lines).toEqual([text]);
  });

  it.each([
    ["a word and its particle", "フリーリストにブロックがあるか", ["フリーリストに", "ブロックがあるか"]],
    ["a verb of two stems", "悲観モードへ切り替える条件に当たるか", ["悲観モードへ切り替える", "条件に当たるか"]],
    ["a word like その and what it points at", "レコードをその場で書き換える", ["レコードをその場で", "書き換える"]],
    [
      "words with only a space between them",
      "B+Tree がページ ID でページを要求する",
      ["B+Tree がページ ID で", "ページを要求する"],
    ],
    [
      "a bracket and what is in it",
      "リーフノードのページラッチを X で取る (楽観モード)",
      ["リーフノードの", "ページラッチを X で", "取る (楽観モード)"],
    ],
    [
      "a comma and the word before it",
      "ノードを再編成すれば、レコードが入るか",
      ["ノードを再編成すれば、", "レコードが入るか"],
    ],
  ])("does not break in %s", (_, text, expected) => {
    // WHEN
    const lines = linesOf(text);

    // THEN
    expect(lines).toEqual(expected);
  });

  it("breaks a text into lines of about the same width", () => {
    // GIVEN: a text a little wider than one line, which would leave one word on the second line
    const text = "ページテーブルに登録し、midpoint に入れる";

    // WHEN
    const widths = linesOf(text).map(widthOf);

    // THEN
    expect(widths).toHaveLength(2);
    expect(Math.min(...widths)).toBeGreaterThan(MOST_WIDTH / 2);
  });

  it("says all of the text of every step of the models", () => {
    // WHEN
    const said = texts.map((text) => linesOf(text).join("").replaceAll(" ", ""));

    // THEN
    expect(said).toEqual(texts.map((text) => text.replaceAll(" ", "")));
  });
});
