import { describe, expect, it } from "vite-plus/test";
import { coverageSections, type SpecSections } from "../extract/coverage-sections.ts";
import { pageDisplays } from "./display-coverage.ts";
import { shownText } from "./display-words.ts";

const markdown = [
  "# 題",
  "",
  "## 一",
  "",
  "- 固定 (MySQL は可変)",
  "- 別 (MySQL は別)",
  "",
  "## 二",
  "",
  "- 固定 (MySQL は可変)",
].join("\n");
const spec: SpecSections = new Map([["m/a.md", coverageSections(markdown, "m/a.md")]]);

describe("pageDisplays", () => {
  it("trims on every page the texts a coverage names in trim, but on a page that shows them untrimmed as its own", () => {
    // GIVEN
    const displays = pageDisplays(
      {
        m: { finished: [], sections: { "m/a.md#一": { read: ["固定", "別"], trim: ["固定"] } } },
        n: { finished: [], sections: { "m/a.md#二": { read: ["固定"] } } },
      },
      spec,
    );
    const shown = (page: string, text: string) => shownText(displays(page), text);

    // WHEN
    const result = [
      shown("m", "固定 (MySQL は可変)"),
      shown("m", "別 (MySQL は別)"),
      shown("n", "固定 (MySQL は可変)"),
      shown("o", "固定 (MySQL は可変)"),
      shown("n", "MySQL での仕様"),
    ];

    // THEN
    expect(result).toEqual(["固定", "別 (MySQL は別)", "固定 (MySQL は可変)", "固定", "MySQL の仕様"]);
  });
});
