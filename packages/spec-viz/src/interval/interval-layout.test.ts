import { describe, expect, it } from "vite-plus/test";
import type { PageInterval } from "../../site/intervals.ts";
import type { UiTexts } from "../../site/ui-texts.ts";
import { intervalText, place } from "./interval-layout.ts";

const interval: PageInterval = {
  id: "m/a.md#上限",
  title: "上限",
  at: 0,
  stages: ["受付", "認証", "待つ"],
  repeat: { from: 1, to: 2 },
  limits: [
    { name: "確立", description: "`a` を防ぐ", spans: [{ from: 0, to: 1 }] },
    { name: "接続数", description: "b", spans: [{ at: 0 }] },
  ],
};

describe("place", () => {
  it("puts a row of each limit above the stages on a wide screen, a span over its stages and the arrows between", () => {
    // WHEN
    const at = place(interval, false);

    // THEN
    expect(at.columns).toBe(
      "var(--interval-stage) var(--interval-arrow) var(--interval-stage) var(--interval-arrow) var(--interval-stage)",
    );
    expect([at.span(0, { from: 0, to: 1 }), at.span(1, { at: 0 }), at.stage(2), at.arrow(0)]).toEqual([
      { gridRow: 1, gridColumn: "1 / 4" },
      { gridRow: 2, gridColumn: "1" },
      { gridRow: 3, gridColumn: 5 },
      { gridRow: 3, gridColumn: 2 },
    ]);
    expect(at.repeat({ from: 1, to: 2 })).toEqual({ gridRow: 4, gridColumn: "3 / 6", "--stages": 2 });
  });

  it("turns the grid on a narrow screen: the stages down, a column of each limit beside them, a limit of points first", () => {
    // WHEN
    const at = place(interval, true);

    // THEN
    expect([at.span(1, { at: 0 }), at.span(0, { from: 0, to: 1 }), at.stage(1), at.repeat({ from: 1, to: 2 })]).toEqual(
      [
        { gridRow: "1", gridColumn: 3 },
        { gridRow: "1 / 4", gridColumn: 4 },
        { gridRow: 3, gridColumn: 2 },
        { gridRow: "3 / 6", gridColumn: 1, "--stages": 2 },
      ],
    );
    expect(at.order).toEqual([1, 0]);
  });

  it("keeps the limits in the order of the list on a wide screen", () => {
    // WHEN
    const result = place(interval, false).order;

    // THEN
    expect(result).toEqual([0, 1]);
  });

  it("counts the characters of the longest name of a limit", () => {
    // WHEN
    const result = place(interval, true).longestName;

    // THEN
    expect(result).toBe(3);
  });
});

describe("intervalText", () => {
  it("reads the stages, which of them repeat, and each limit with its stages and description", () => {
    // GIVEN
    const words = {
      stages: "Stages",
      repeat: "From {from} to {to} repeats.",
      limits: "Limits",
      span: "{from} to {to}",
      point: "at {stage}",
      limit: "{name}: {spans}. {description}",
    } as UiTexts["intervals"];

    // WHEN
    const result = intervalText(interval, words).map((group) => [group.heading, group.items.map((item) => item.text)]);

    // THEN
    expect(result).toEqual([
      ["Stages", ["受付", "認証", "待つ", "From 認証 to 待つ repeats."]],
      ["Limits", ["確立: 受付 to 認証. a を防ぐ", "接続数: at 受付. b"]],
    ]);
  });
});
