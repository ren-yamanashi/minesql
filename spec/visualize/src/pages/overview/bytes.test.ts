import { describe, expect, it } from "vite-plus/test";
import { findNode } from "../operate/tree";
import { type Bytes, bytesOf } from "./bytes";
import { hasBytes } from "./map/panels";
import { nodeOpenings } from "./node-figure";
import type { Step } from "./place";
import { nodePageOf, sampleTree } from "./sample";

const leaf = findNode(sampleTree, "page7");
const root = findNode(sampleTree, sampleTree.root);
const namesOf = ({ cells }: Bytes): string[] => cells.map(({ name }) => name);

describe("bytesOf", () => {
  it("leads from the boxes of a node down to bits, with something to show at every step", () => {
    // GIVEN
    const waiting: Step[] = nodeOpenings(nodePageOf(leaf))
      .map(({ step }) => step)
      .filter(hasBytes);
    const records = nodePageOf(leaf).records.map(({ key }) => `レコード ${key}`);
    const seen = new Set<string>();

    // WHEN
    for (let step = waiting.pop(); step !== undefined; step = waiting.pop()) {
      const bytes = bytesOf(step, leaf);
      expect(bytes.cells.length, bytes.title).toBeGreaterThan(0);
      if (seen.has(bytes.title)) continue;
      seen.add(bytes.title);
      waiting.push(...bytes.cells.flatMap(({ opens }) => opens ?? []));
    }

    // THEN
    expect([...seen].sort()).toEqual(
      [
        "ページヘッダーの欄",
        "ページディレクトリ",
        "下端レコード",
        "上端レコード",
        ...records,
        "レコードヘッダーの 5 バイト",
        "長さの配列の 2 バイトの長さ",
      ].sort(),
    );
  });

  it("puts the header of a record before its origin and its columns after it", () => {
    // WHEN
    const record = bytesOf({ kind: "record", name: "70" }, leaf);

    // THEN
    expect(namesOf(record)[(record.origin ?? 0) - 1]).toBe("レコードヘッダー");
    expect(namesOf(record)[record.origin ?? 0]).toBe("主キーのカラム");
  });

  it("tells the value of the fixed string in the records at both ends", () => {
    // WHEN
    const texts = ["下端レコード", "上端レコード"].map(
      (name) => bytesOf({ kind: "field", name }, leaf).cells.find((cell) => cell.name === "固定の文字列")?.text,
    );

    // THEN
    expect(texts).toEqual(["値は infimum と 0x00", "値は supremum"]);
  });

  it("tells what the bits of a field are for", () => {
    // WHEN
    const { cells } = bytesOf({ kind: "layout", name: "page-header" }, leaf);

    // THEN
    expect(cells.find(({ name }) => name === "確保済みのレコード数")?.text).toContain("値は 1");
  });

  it("says that the bits of a length are not in the order of their addresses", () => {
    // WHEN
    const { axis } = bytesOf({ kind: "layout", name: "length-two-bytes" }, leaf);

    // THEN
    expect(axis).toBe("左からの並びは、アドレスの順ではない");
  });

  it("puts the key and the page number of the child after the origin of a node pointer", () => {
    // WHEN
    const pointer = bytesOf({ kind: "record", name: "0" }, root);

    // THEN
    expect(pointer.title).toBe("ノードポインタ 最小");
    expect(namesOf(pointer).slice(pointer.origin)).toEqual(["境界キー", "子ノードのページ番号"]);
  });

  it("draws the row version in a record of the leaf only", () => {
    // WHEN
    const [record, pointer] = [
      bytesOf({ kind: "record", name: "70" }, leaf),
      bytesOf({ kind: "record", name: "0" }, root),
    ].map(namesOf);

    // THEN
    expect(record).toContain("行バージョン");
    expect(pointer).not.toContain("行バージョン");
  });

  it("tells when a field is used, or when it is there at all", () => {
    // WHEN
    const header = bytesOf({ kind: "layout", name: "page-header" }, root).cells;
    const record = bytesOf({ kind: "record", name: "70" }, leaf).cells;

    // THEN
    expect(header.find(({ name }) => name === "リーフノード用の segment header")?.text).toContain(
      "使うとき: ルートノード",
    );
    expect(record.find(({ name }) => name === "行バージョン")?.text).toContain("あるとき: 行バージョンのあるテーブル");
  });

  it("puts the slot of the supremum record first, since the directory grows toward the start of the page", () => {
    // WHEN
    const { cells } = bytesOf({ kind: "directory", name: "" }, leaf);

    // THEN
    expect(cells.map(({ name, text }) => [name, text])).toEqual([
      ["スロット 1", "上端レコードの起点の位置"],
      ["スロット 0", "下端レコードの起点の位置"],
    ]);
  });
});
