import { describe, expect, it } from "vite-plus/test";
import type { IntervalTexts } from "../c4/texts-yaml-drawings.ts";
import { coverageSections } from "../extract/coverage-sections.ts";
import { pageInterval } from "./intervals.ts";

const sectionOf = (items: string[]) => {
  const section = coverageSections(["# 題", "", "## 上限", "", ...items].join("\n"), "m/a.md").sections[0];
  if (!section) throw new Error("no section");
  return section;
};
const items = ["- 確立の上限: 認証を終えるまで", "- 接続数の上限: 上限に達したら受け付けない"];
const texts: IntervalTexts = {
  title: "上限",
  stages: ["受付", "認証", "待つ"],
  repeat: { from: "認証", to: "待つ" },
  spans: { 確立の上限: [{ from: "受付", to: "認証" }], 接続数の上限: [{ at: "受付" }] },
};

describe("pageInterval", () => {
  it("draws each item of the list over the stages its spans name, in the order the list writes them", () => {
    // WHEN
    const result = pageInterval(sectionOf(items), texts, 100);

    // THEN
    expect(result).toEqual({
      interval: {
        id: "m/a.md#上限",
        title: "上限",
        at: 103,
        stages: ["受付", "認証", "待つ"],
        repeat: { from: 1, to: 2 },
        limits: [
          { name: "確立の上限", description: "認証を終えるまで", spans: [{ from: 0, to: 1 }] },
          { name: "接続数の上限", description: "上限に達したら受け付けない", spans: [{ at: 0 }] },
        ],
      },
    });
  });

  it("lists an item added without spans, an item not of the form 名前: 説明, and a stage that is not one", () => {
    // GIVEN
    const added = [...items, "- 長さの上限: 過大なフレーム", "- 説明のない項目"];
    const wrong: IntervalTexts = { ...texts, spans: { ...texts.spans, 接続数の上限: [{ at: "閉じる" }] } };

    // WHEN
    const result = pageInterval(sectionOf(added), wrong, 0);

    // THEN
    expect(result).toEqual({
      errors: ["an item of the list is not of the form 名前: 説明", "no spans for 長さの上限", "閉じる is not a stage"],
    });
  });

  it("lists an item with more under it than its text, as a nested list", () => {
    // GIVEN
    const nested = [...items, "  - 既定値は 64MB"];

    // WHEN
    const result = pageInterval(sectionOf(nested), texts, 0);

    // THEN
    expect(result).toEqual({
      errors: ["the item 接続数の上限: 上限に達したら受け付けない has more under it than 名前: 説明"],
    });
  });

  it("lists spans of no item and a span that ends before it starts", () => {
    // GIVEN
    const wrong: IntervalTexts = {
      ...texts,
      spans: { ...texts.spans, 確立の上限: [{ from: "待つ", to: "受付" }], 他: [] },
    };

    // WHEN
    const result = pageInterval(sectionOf(items), wrong, 0);

    // THEN
    expect(result).toEqual({ errors: ["他 is not an item", "a span of 確立の上限 ends before it starts"] });
  });
});
