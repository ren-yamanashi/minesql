import { describe, expect, it } from "vite-plus/test";
import { intBytes, lengthBytes, textBytes } from "./bytes";

describe("intBytes", () => {
  it.each([
    [1, "80 00 00 01"],
    [0, "80 00 00 00"],
    [-1, "7F FF FF FF"],
    [2147483647, "FF FF FF FF"],
    [-2147483648, "00 00 00 00"],
  ])("%i を、仕様書と同じ置き方のバイト列にする", (value, expected) => {
    // WHEN
    const bytes = intBytes(value);

    // THEN
    expect(bytes.join(" ")).toBe(expected);
  });
});

describe("textBytes", () => {
  it("文字列を utf8mb4 のバイト列にする", () => {
    // WHEN
    const bytes = textBytes("あa");

    // THEN
    expect(bytes).toEqual(["E3", "81", "82", "61"]);
  });
});

describe("lengthBytes", () => {
  it.each([
    ["最大長が 255 以下なら、長くても 1 バイト", 200, 255, ["C8"]],
    ["長さが 127 以下なら 1 バイト", 127, 400, ["7F"]],
    ["どちらも超えれば 2 バイトで、起点に近い後ろのバイトに印を立てる", 300, 400, ["2C", "81"]],
  ])("%s", (_, length, max, expected) => {
    // WHEN
    const bytes = lengthBytes(length, max);

    // THEN
    expect(bytes).toEqual(expected);
  });
});
