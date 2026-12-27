import { describe, expect, it } from "vite-plus/test";
import type { Position } from "./layout-model";
import { positionText, startOfPosition } from "./position";

describe("startOfPosition", () => {
  it.each<[string, Position, number | undefined]>([
    ["a byte", 38, 304],
    ["the upper bits of a byte", { offset: -5, bits: "上位 4" }, -40],
    ["the lower bits of a byte", { offset: -3, bits: "下位 3" }, -19],
    ["the upper bits of two bytes", { offsets: [-4, -3], bits: "上位 13" }, -32],
    ["whole bytes", { offset: -2 }, -16],
    ["an order", { order: 1 }, undefined],
    ["neighbors", { after: "a", before: "b" }, undefined],
    ["a sentence", "残りの 14 ビット", undefined],
  ])("reads %s", (_, at, expected) => {
    // GIVEN: a position the schema allows

    // WHEN
    const start = startOfPosition(at);

    // THEN
    expect(start).toBe(expected);
  });
});

describe("positionText", () => {
  it.each<[Position, string]>([
    [38, "起点 + 38"],
    [{ offset: -5, bits: "上位 4" }, "起点 − 5 の上位 4 ビット"],
    [{ order: 2 }, "起点から先頭方向へ 2 番目"],
    [{ after: "a", before: "b" }, "「a」の直後から「b」の直前まで"],
    [{ before: "b" }, "「b」の直前"],
    ["残りの 14 ビット", "残りの 14 ビット"],
  ])("writes %j in words", (at, expected) => {
    // GIVEN: a position the schema allows

    // WHEN
    const text = positionText(at, "起点", "backward");

    // THEN
    expect(text).toBe(expected);
  });
});
