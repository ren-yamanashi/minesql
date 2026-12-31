import { describe, expect, it } from "vite-plus/test";
import { MAX_FILL, MIN_FILL } from "../scale";
import { emptyPage, type Kind, type Page } from "../server";
import { type Judgement, judge, reservedSpace } from "./space";

const pageWith = (count: number, free: number): Page => ({
  ...emptyPage(5, 0),
  records: Array.from({ length: count }, (_, at) => ({ entry: { key: at, value: at }, size: 100 })),
  free,
});

describe("judge", () => {
  // An insert on a page with two records takes 1 byte more for the page directory, and one with three takes none
  it.each<[string, number, number, number, Judgement["row"]]>([
    ["the record and the slot take just the free space", 2, 101, 0, "otherwise"],
    ["the slot does not fit", 2, 100, 0, "cases.1"],
    ["the record takes just the free space", 3, 100, 0, "otherwise"],
    ["the record does not fit", 3, 99, 0, "cases.1"],
    ["the record does not fit on a page with one record", 1, 99, 0, "cases.1"],
    ["just the reserved space is left", 3, 150, 50, "otherwise"],
    ["less than the reserved space is left", 3, 149, 50, "cases.3"],
    ["the slot makes the rest less than the reserved space", 2, 150, 50, "cases.3"],
    ["less than the reserved space is left on a page with one record", 1, 149, 50, "cases.2"],
  ])("when %s", (_, count, free, reserved, row) => {
    // WHEN
    const judged = judge(pageWith(count, free), 100, reserved);

    // THEN
    expect(judged.row).toBe(row);
  });
});

describe("reservedSpace", () => {
  it("takes the fill factors from 10 to 100", () => {
    // THEN
    expect([MIN_FILL, MAX_FILL]).toEqual([10, 100]);
  });

  it.each<[Kind, number, number]>([
    ["secondary", 100, 0],
    ["same order", 100, 1024],
    ["new order", 100, 1024],
    ["same order", 99, 163],
    ["secondary", 80, 3276],
    ["secondary", 10, 14745],
  ])("of a %s with the fill factor %i is %i bytes", (kind, fill, expected) => {
    // WHEN
    const reserved = reservedSpace({ kind, settings: { fill, threads: 2, size: 500, memory: 32 } });

    // THEN
    expect(reserved).toBe(expected);
  });
});
