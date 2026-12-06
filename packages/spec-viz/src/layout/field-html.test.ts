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
  it("コードの範囲を code にし、ほかの文字をエスケープする", () => {
    // WHEN
    // THEN
    expect(inlineHtml("`$A$` と <b> & `a<b`")).toBe("<code>$A$</code> と &lt;b&gt; &amp; <code>a&lt;b</code>");
  });
});

describe("fieldHtml", () => {
  it("オフセット、大きさ、意味を並べる", () => {
    // GIVEN: input(LayoutField)
    const field: LayoutField = { name: "salt", offset: "7", size: "20", bytes: 20, meaning: "`$` 以外" };

    // WHEN
    const result = fieldHtml(field, words);

    // THEN
    expect(result).toBe('<p class="tooltip-place">オフセット 7、大きさ 20</p><p><code>$</code> 以外</p>');
  });

  it("オフセットのない表の欄と、意味のない欄では、ないものを出さない", () => {
    // GIVEN: input(LayoutField)
    const field: LayoutField = { name: "番号", size: "0xFF で区切る", meaning: "" };

    // WHEN
    const result = fieldHtml(field, words);

    // THEN
    expect(result).toBe('<p class="tooltip-place">大きさ 0xFF で区切る</p>');
  });
});
