import { describe, expect, it } from "vite-plus/test";
import type { LayoutField } from "../../site/layouts.ts";
import type { UiTexts } from "../../site/ui-texts.ts";
import { fieldHtml, inlineHtml } from "./field-html.ts";

const words = {
  heading: "",
  hint: "",
  continued: "",
  shrunk: "",
  offset: "オフセット {offset}",
  size: "大きさ {size}",
  separator: "、",
} satisfies UiTexts["layouts"];

describe("inlineHtml", () => {
  it("turns code spans into code and escapes the other characters", () => {
    // WHEN
    // THEN
    expect(inlineHtml("`$A$` と <b> & `a<b`")).toBe("<code>$A$</code> と &lt;b&gt; &amp; <code>a&lt;b</code>");
  });

  it("breaks the line where the text writes a line break, and lets a name break after an underscore", () => {
    // WHEN
    // THEN
    expect(inlineHtml("仕組み\n`column_statistics` を読む")).toBe(
      "仕組み<br><code>column_<wbr>statistics</code> を読む",
    );
  });
});

describe("fieldHtml", () => {
  it("lists the offset, the size and the meaning", () => {
    // GIVEN: input(LayoutField)
    const field: LayoutField = { name: "salt", offset: "7", size: "20", bytes: 20, meaning: "`$` 以外" };

    // WHEN
    const result = fieldHtml(field, words);

    // THEN
    expect(result).toBe('<p class="tooltip-place">オフセット 7、大きさ 20</p><p><code>$</code> 以外</p>');
  });

  it("leaves out what is missing for a field of a table without offsets and a field without a meaning", () => {
    // GIVEN: input(LayoutField)
    const field: LayoutField = { name: "番号", size: "0xFF で区切る", meaning: "" };

    // WHEN
    const result = fieldHtml(field, words);

    // THEN
    expect(result).toBe('<p class="tooltip-place">大きさ 0xFF で区切る</p>');
  });

  it("tells no size for a field without one, such as a cell of a band of items", () => {
    // GIVEN: input(field)
    const field = { meaning: "MineSQL は常に 0 バイト" };

    // WHEN
    const result = fieldHtml(field, words);

    // THEN
    expect(result).toBe("<p>MineSQL は常に 0 バイト</p>");
  });
});
