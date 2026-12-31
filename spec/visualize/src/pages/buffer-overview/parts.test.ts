import { describe, expect, it } from "vite-plus/test";
import { BUFFER, models } from "../../model/model";
import { attributesOf } from "../buffer-operate/block-detail";
import { startPool } from "../buffer-operate/pool";
import { DIRECTORY_NAME, files, SEGMENT, SLOTS } from "./doublewrite-files";
import { COUNT_TITLE, DOUBLEWRITE_TITLE, LIST_TITLES, LISTS } from "./levels";
import { partTexts } from "./parts";

describe("partTexts", () => {
  it("has a text for every part that the panels name", () => {
    // GIVEN
    const names = [
      "バッファプール",
      "ブロック",
      "ページクリーナー",
      "New Sublist",
      "Old Sublist",
      "midpoint",
      ...LISTS.map((list) => LIST_TITLES[list]),
      DOUBLEWRITE_TITLE,
      COUNT_TITLE,
      "オプティマイザ",
      DIRECTORY_NAME,
      SEGMENT,
      SLOTS,
      ...files.map(({ name }) => name),
    ];

    // THEN
    expect(names.filter((name) => partTexts[name] === undefined)).toEqual([]);
  });

  it("has a text for every attribute of a block that the page shows", () => {
    // GIVEN
    const [block] = startPool().blocks;

    // WHEN
    const names = attributesOf(block, false).map(([name]) => name);

    // THEN
    expect(names.filter((name) => partTexts[name] === undefined)).toEqual([]);
  });

  it("names the attributes of a block as the model does", () => {
    // GIVEN
    const elements = models[BUFFER].elements as Record<string, { attributes?: object }>;
    const inModel = Object.keys(elements["buffer.block"].attributes ?? {});
    const [block] = startPool().blocks;

    // WHEN
    const names = attributesOf(block, false).map(([name]) => name);

    // THEN
    expect(names.filter((name) => !inModel.includes(name))).toEqual([]);
  });
});
