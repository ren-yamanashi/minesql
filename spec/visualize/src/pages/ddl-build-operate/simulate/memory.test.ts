import { describe, expect, it } from "vite-plus/test";
import { DEFAULT_SETTINGS, type Kind } from "../server";
import { divideMemory, type EntryMemory, entriesIn, KIB } from "./memory";

describe("divideMemory", () => {
  it("leaves 192 KiB of 1 MiB for each of 4 threads that make one index, as in the example of the specification", () => {
    // WHEN
    const memory = divideMemory(1024 * KIB, 4, 1);

    // THEN
    expect(memory).toMatchObject({ share: 256 * KIB, buffer: 64 * KIB, size: 192 * KIB });
  });

  // The sizes are in KiB, on both sides of each bound of the rules
  it.each<[number, number, EntryMemory["bufferRow"], number, EntryMemory["row"]]>([
    [15, 12, "rows.1", 16, "cases.1"],
    [16, 12, "rows.1", 16, "cases.2"],
    [23, 12, "rows.1", 23, "cases.2"],
    [24, 12, "rows.1", 12, "otherwise"],
    [64, 12, "rows.1", 52, "otherwise"],
    [65, 32, "rows.2", 33, "otherwise"],
    [255, 32, "rows.2", 223, "otherwise"],
    [256, 64, "rows.3", 192, "otherwise"],
    [511, 64, "rows.3", 447, "otherwise"],
    [512, 128, "rows.4", 384, "otherwise"],
    [1023, 128, "rows.4", 895, "otherwise"],
    [1024, 512, "rows.5", 512, "otherwise"],
    [2047, 512, "rows.5", 1535, "otherwise"],
    [2048, 1024, "rows.6", 1024, "otherwise"],
  ])("takes from a share of %i KiB the buffer of %i KiB (%s), and leaves %i KiB (%s)", (share, ...expected) => {
    // GIVEN
    const [buffer, bufferRow, size, row] = expected;

    // WHEN
    const memory = divideMemory(share * 6 * KIB, 2, 3);

    // THEN
    expect(memory).toEqual({ share: share * KIB, buffer: buffer * KIB, bufferRow, size: size * KIB, row });
  });
});

describe("entriesIn", () => {
  it.each<[Kind, number]>([
    ["secondary", 5],
    ["same order", 6],
    ["new order", 5],
  ])("counts the whole entries that the memory of a thread holds for a %s: %i", (kind, expected) => {
    // THEN
    expect(entriesIn(kind, DEFAULT_SETTINGS)).toBe(expected);
  });
});
