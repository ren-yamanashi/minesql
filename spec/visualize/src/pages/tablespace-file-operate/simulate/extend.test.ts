import { describe, expect, it } from "vite-plus/test";
import { LARGE_MIB, MIB } from "../scale";
import { tableGrowth, undoWidthAfter } from "./extend";

describe("undoWidthAfter", () => {
  it("doubles the width of an extension under 100 milliseconds after the one before, up to 256 MiB", () => {
    // GIVEN
    const widths = [16, 64, 128, 200, 256];

    // WHEN
    const changed = widths.map((width) => undoWidthAfter(width, "quick"));

    // THEN
    expect(changed.map(({ width }) => width)).toEqual([32, 128, 256, 256, 256]);
    expect(new Set(changed.map(({ part }) => part))).toEqual(new Set(["rows.100 ミリ秒未満"]));
  });

  it("halves a width over 16 MiB of an extension 100 milliseconds or more after the one before", () => {
    // GIVEN
    const widths = [16, 32, 64, 256];

    // WHEN
    const changed = widths.map((width) => undoWidthAfter(width, "slow"));

    // THEN
    expect(changed.map(({ width }) => width)).toEqual([16, 16, 32, 128]);
    expect(new Set(changed.map(({ part }) => part))).toEqual(new Set(["rows.100 ミリ秒以上"]));
  });
});

describe("tableGrowth", () => {
  it("grows a file under 32 MiB by 1 extent, and a file of 32 MiB or more by 4 extents", () => {
    // GIVEN
    const pages = [5, LARGE_MIB * MIB - 1, LARGE_MIB * MIB, LARGE_MIB * MIB + 1];

    // WHEN
    const growths = pages.map(tableGrowth);

    // THEN
    expect(growths).toEqual([
      { growth: 1, part: "cases.1" },
      { growth: 1, part: "cases.1" },
      { growth: 4, part: "otherwise" },
      { growth: 4, part: "otherwise" },
    ]);
  });
});
