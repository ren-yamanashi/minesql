import { describe, expect, it } from "vite-plus/test";
import { BUFFER, models } from "../../model/model";
import { bufferRules } from "../buffer-operate/model-text";
import type { Link } from "../rules/model";
import { CLEANER, DIRECTORY_NAME, doublewriteTexts, files, SEGMENT, SINGLE, SLOTS } from "./doublewrite-files";

type Linked = { links?: Link[] };
type Step = Linked & { actor?: string };

const elements = models[BUFFER].elements as unknown as Record<string, { name: string }>;
const flows = models[BUFFER].flows as unknown as Record<string, { steps: Record<string, Step> }>;

const FILE = "elements.buffer.doublewrite.file";

const stepsOf = (flow: string): Step[] => Object.values(flows[flow].steps);

const linksTo = ({ links = [] }: Linked, to: string): Link[] => links.filter((link) => link.to === to);

describe("files", () => {
  it("has the two files of the model, each with its parts in the order of its pages and with its size", () => {
    // GIVEN
    const segments = [
      { name: "まとめ書き用の区画", from: 0, pages: 128 },
      { name: "まとめ書き用の区画", from: 128, pages: 128 },
    ];

    // THEN
    expect(files).toEqual([
      {
        name: "#ib_16384_0.dblwr",
        kind: "フラッシュリストからの書き出し用",
        write: "フラッシュリストからの書き出し",
        regions: segments,
        size: {
          formula: "区画のページ数 × 2 × ページサイズ",
          given: "既定の値",
          expression: "128 × 2 × 16 KB",
          total: "4 MiB",
        },
      },
      {
        name: "#ib_16384_1.dblwr",
        kind: "LRU の末尾からの書き出し用",
        write: "LRU の末尾からの書き出し",
        regions: [...segments, { name: "単一ページ用の区画", from: 256, pages: 512 }],
        size: {
          formula: "(区画のページ数 × 2 + 512) × ページサイズ",
          given: "既定の値",
          expression: "(128 × 2 + 512) × 16 KB",
          total: "12 MiB",
        },
      },
    ]);
  });

  it("has as many files as the model counts", () => {
    // GIVEN
    const [count] = bufferRules["dblwr-file-names"].quantities ?? [];

    // THEN
    expect(files).toHaveLength(Number(count.value));
  });

  it("has the size that the pages of each file take at the page size in its name", () => {
    // WHEN
    const sizes = files.map(({ name, regions }) => {
      const [pageSize] = (name.match(/\d+/g) ?? []).map(Number);
      const pages = regions.reduce((sum, region) => sum + region.pages, 0);
      return `${(pages * pageSize) / 2 ** 20} MiB`;
    });

    // THEN
    expect(sizes).toEqual(files.map(({ size }) => size.total));
  });
});

describe("CLEANER", () => {
  it("is the thread whose round writes a copy to the files for the pages of both lists", () => {
    // GIVEN
    const round = Object.entries(flows["cleaner-round"].steps);

    // WHEN
    const writing = round.filter(([, step]) => linksTo(step, "flows.write-page").length > 0).map(([id]) => id);
    const copying = stepsOf("write-page").filter((step) => linksTo(step, FILE).length > 0);

    // THEN
    expect(CLEANER).toBe(elements["buffer.pageCleaner"].name);
    expect(writing).toEqual(["handle-lru", "flush-list", "idle-flush"]);
    expect(copying).toHaveLength(1);
  });
});

describe("SINGLE", () => {
  it("is a write of a thread to the part of the files that the rule of the slots is of", () => {
    // GIVEN
    const slots = bufferRules["dblwr-single-slots"];
    const [part] = linksTo(slots, "elements.buffer.doublewrite").map((link) => link.part);

    // WHEN
    const copying = stepsOf("single-page-flush").filter((step) => linksTo(step, FILE).length > 0);

    // THEN
    expect(linksTo(slots, "flows.single-page-flush")).toHaveLength(1);
    expect(copying.map(({ actor }) => actor)).toContain(SINGLE.thread);
    expect(copying.flatMap((step) => linksTo(step, "elements.buffer.doublewrite").map((link) => link.part))).toEqual([
      part,
    ]);
  });

  it("has its slots only in the file for the pages of the tail of the LRU list", () => {
    // WHEN
    const kinds = files.filter(({ regions }) => regions.some(({ name }) => name === SLOTS)).map(({ kind }) => kind);

    // THEN
    expect(kinds).toEqual(["LRU の末尾からの書き出し用"]);
  });
});

describe("doublewriteTexts", () => {
  it("has a text without marks of code for every name of the picture", () => {
    // GIVEN
    const names = [DIRECTORY_NAME, SEGMENT, SLOTS, ...files.map(({ name }) => name)];

    // WHEN
    const texts = names.map((name) => doublewriteTexts[name]);

    // THEN
    expect(names).toContain("データディレクトリ");
    expect(texts.filter((text) => text === undefined || text === "" || text.includes("`"))).toEqual([]);
  });

  it.each([
    { rule: "dblwr-place", name: DIRECTORY_NAME },
    { rule: "dblwr-file-names", name: files[0].name },
    { rule: "dblwr-segments", name: SEGMENT },
    { rule: "dblwr-segment-pages", name: SEGMENT },
    { rule: "dblwr-single-slots", name: SLOTS },
  ])("says the sentences of the rule $rule for $name", ({ rule, name }) => {
    // GIVEN
    const body = bufferRules[rule];
    const sentences = [
      ...("statement" in body ? [body.statement] : []),
      ...("expression" in body ? [body.expression] : []),
      ...(body.notes ?? []),
    ];

    // WHEN
    const missing = sentences.filter((sentence) => !doublewriteTexts[name].includes(sentence.replaceAll("`", "")));

    // THEN
    expect(sentences.length).toBeGreaterThan(0);
    expect(missing).toEqual([]);
  });

  it.each(files)("says what the file $name is for, in the words of the model", ({ name, kind }) => {
    // GIVEN
    const table = bufferRules["dblwr-files"];
    const rows = table.shape === "lookup" ? table.rows : [];

    // WHEN
    const [numbers] = rows.filter(({ value }) => value[0] === kind).map(({ key }) => key[0]);

    // THEN
    expect(numbers).toBeDefined();
    expect(doublewriteTexts[name]).toContain(`${numbers}は、${kind}`);
  });
});
