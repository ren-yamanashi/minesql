import { describe, expect, it } from "vite-plus/test";
import { coverageSections, type SpecSections } from "../extract/coverage-sections.ts";
import { cutErrors, pageDisplays } from "./display-coverage.ts";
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
  "",
  "## 三",
  "",
  "- 既定は MySQL と同じ 8",
  "",
  "## 四",
  "",
  "- 既定は MySQL と同じ 8",
].join("\n");
const spec: SpecSections = new Map([["m/a.md", coverageSections(markdown, "m/a.md")]]);
const rewordings = [{ words: "MySQL と同じ" }];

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

  it("rewords on every page the texts a coverage names in reword, but on a page that shows them as written as its own", () => {
    // GIVEN
    const displays = pageDisplays(
      {
        m: { finished: [], sections: { "m/a.md#三": { read: ["既定は"], reword: { 既定は: rewordings } } } },
        n: { finished: [], sections: { "m/a.md#四": { read: ["既定は"] } } },
      },
      spec,
    );

    // WHEN
    const result = ["m", "n", "o"].map((page) => shownText(displays(page), "既定は MySQL と同じ 8"));

    // THEN
    expect(result).toEqual(["既定は 8", "既定は MySQL と同じ 8", "既定は 8"]);
  });
});

describe("cutErrors", () => {
  it("lists a text a section trims or rewords otherwise than another, and passes one two sections reword alike", () => {
    // GIVEN
    const pages = {
      m: {
        finished: [],
        sections: { "m/a.md#一": { trim: ["固定"] }, "m/a.md#三": { reword: { 既定は: rewordings } } },
      },
      n: {
        finished: [],
        sections: {
          "m/a.md#二": { reword: { 固定: [{ words: "(MySQL は可変)" }] } },
          "m/a.md#四": { reword: { 既定は: [{ words: "MySQL と同じ 8", with: "8" }] } },
        },
      },
      o: { finished: [], sections: { "m/a.md#四": { reword: { 既定は: rewordings } } } },
    };

    // WHEN
    const result = cutErrors(pages, spec);

    // THEN
    expect(result).toEqual([
      "n coverage m/a.md#二: 固定 (MySQL は可変) is trimmed or reworded otherwise in m coverage m/a.md#一",
      "n coverage m/a.md#四: 既定は MySQL と同じ 8 is trimmed or reworded otherwise in m coverage m/a.md#三",
    ]);
  });
});
