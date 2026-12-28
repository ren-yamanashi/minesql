import { describe, expect, it } from "vite-plus/test";
import { BUFFER, models } from "../../model/model";
import { attributesOf } from "../buffer-operate/block-detail";
import { blockOf, startPool } from "../buffer-operate/pool";
import { IO, LATCHES, lsnAxis, STATES, timeAxis } from "./block-figure";
import { pool } from "./levels";

type Attributes = Record<string, { values?: string[] }>;

const inModel = (models[BUFFER].elements as Record<string, { attributes?: Attributes }>)["buffer.block"].attributes;

describe("STATES and IO", () => {
  it.each([
    { attribute: "状態", choices: STATES },
    { attribute: "I/O の状態", choices: IO },
  ])("has the values that the model gives $attribute, in its order", ({ attribute, choices }) => {
    // WHEN
    const names = choices.map(({ name }) => name);

    // THEN
    expect(names).toEqual(inModel?.[attribute].values);
  });
});

describe("choices", () => {
  it.each([
    { attribute: "状態", choices: STATES },
    { attribute: "I/O の状態", choices: IO },
    { attribute: "ラッチ", choices: LATCHES },
  ])("have the value of $attribute of every block of the picture", ({ attribute, choices }) => {
    // GIVEN
    const names = choices.map(({ name }) => name);

    // WHEN
    const values = pool.blocks.map((block) => new Map(attributesOf(block, false)).get(attribute));

    // THEN
    expect(values.filter((value) => !names.includes(value ?? ""))).toEqual([]);
  });
});

describe("lsnAxis", () => {
  it("has both LSNs of a dirty block, with the changes between them", () => {
    // GIVEN
    const block = blockOf(pool, pool.flush[0]);

    // WHEN
    const { marks, span } = lsnAxis(block);

    // THEN
    expect(marks.map(({ name, value }) => [name, value])).toEqual([
      ["最初の変更の LSN", `LSN ${block.oldestLsn}`],
      ["最新の変更の LSN", `LSN ${block.newestLsn}`],
    ]);
    expect(span).toEqual({ from: marks[0].at, to: marks[1].at, text: "データファイルに書いていない変更" });
  });

  it("has nothing for a block without a page", () => {
    // GIVEN
    const [block] = startPool().blocks;

    // WHEN
    const axis = lsnAxis(block);

    // THEN
    expect(axis).toEqual({ marks: [] });
  });
});

describe("timeAxis", () => {
  it("has the first access and the time one second after it, from which the block is promoted", () => {
    // GIVEN
    const [block] = startPool().blocks;

    // WHEN
    const { marks, span } = timeAxis({ ...block, accessedAt: 3 });

    // THEN
    expect(marks.map(({ value }) => value)).toEqual(["3 秒", "4 秒"]);
    expect(span?.from).toBe(marks[1].at);
  });

  it("has nothing for a block that was not accessed", () => {
    // GIVEN
    const [block] = startPool().blocks;

    // WHEN
    const axis = timeAxis(block);

    // THEN
    expect(axis).toEqual({ marks: [] });
  });
});
