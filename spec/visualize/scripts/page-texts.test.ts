import { describe, expect, it } from "vite-plus/test";
import { listsOf, textsOfCode, textsOfItem } from "./page-texts";

describe("listsOf", () => {
  it("puts the texts of a module in the list of the module, and the texts of the other files in the shared list", () => {
    // GIVEN
    const lock = { module: "011_storage/008_lock", texts: ["ロック"] };
    const header = { module: undefined, texts: ["項目"] };

    // WHEN
    const lists = listsOf([
      ["011_storage/008_lock:elements.lock", lock],
      ["src/shell/shell.tsx", header],
    ]);

    // THEN
    expect([...lists.keys()]).toEqual(["011_storage/008_lock.json", "shared.json"]);
    expect(JSON.parse(lists.get("011_storage/008_lock.json")!)).toEqual({ "011_storage/008_lock:elements.lock": lock });
    expect(JSON.parse(lists.get("shared.json")!)).toEqual({ "src/shell/shell.tsx": { texts: ["項目"] } });
  });

  it("leaves out a place without texts", () => {
    // WHEN
    const lists = listsOf([["src/shell/address.ts", { module: undefined, texts: [] }]]);

    // THEN
    expect(lists.size).toBe(0);
  });
});

describe("textsOfItem", () => {
  it("gives the Japanese sentences and the Japanese keys at any depth, each once", () => {
    // GIVEN
    const item = { text: "ブロックを使う", attributes: { 状態: { type: "enum", values: ["空", "空"] } } };

    // WHEN
    const texts = textsOfItem("block", item);

    // THEN
    expect(texts).toEqual(["ブロックを使う", "状態", "空"]);
  });

  it("gives the ID when it is a word that a page shows", () => {
    // WHEN
    const texts = textsOfItem("ダーティーページ", { text: "書き出していないページ" });

    // THEN
    expect(texts).toEqual(["ダーティーページ", "書き出していないページ"]);
  });

  it("leaves out where the item comes from, and the names of the parts of an item", () => {
    // GIVEN
    const item = { source: { section: "ブロック", lines: [1] }, links: [{ part: "attributes.状態" }], text: "持つ" };

    // WHEN
    const texts = textsOfItem("block", item);

    // THEN
    expect(texts).toEqual(["持つ"]);
  });
});

describe("textsOfCode", () => {
  it("gives the strings and the names of the fields, and leaves out the comments and the English", () => {
    // GIVEN
    const code = `import x from "./読まない"; // 理由\nconst a = { 状態: "空", kind: "free" };`;

    // WHEN
    const texts = textsOfCode("a.ts", code);

    // THEN
    expect(texts).toEqual(["状態", "空"]);
  });

  it("puts a mark in a template where the code puts a value, and gives the texts inside the value", () => {
    // GIVEN
    const code = 'const a = `ページ ${isLeaf ? "リーフ" : id} を読む`;';

    // WHEN
    const texts = textsOfCode("a.ts", code);

    // THEN
    expect(texts).toEqual(["ページ {…} を読む", "リーフ"]);
  });

  it("gives a sentence that elements cut as one text, with the texts of the attributes and of the values", () => {
    // GIVEN
    const code = `const a = <p title="題"><b>ラッチ</b>を{"、"}{n}{open ? "開く" : ""}で取る</p>;`;

    // WHEN
    const texts = textsOfCode("a.tsx", code);

    // THEN
    expect(texts).toEqual(["ラッチを、{…}{…}で取る", "題", "開く"]);
  });

  it("gives the texts of two elements apart when nothing is written between them", () => {
    // GIVEN
    const code = "const a = <ul><li>一つ目</li><li>二つ目</li></ul>;";

    // WHEN
    const texts = textsOfCode("a.tsx", code);

    // THEN
    expect(texts).toEqual(["一つ目", "二つ目"]);
  });

  it("fails on a file that does not parse", () => {
    // THEN
    expect(() => textsOfCode("a.ts", "const = ;")).toThrow("a.ts");
  });
});
