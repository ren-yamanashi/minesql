import { describe, expect, it } from "vite-plus/test";
import type { RowLogRecord } from "../server";
import { contentsOf } from "./record-contents";

const row = { key: 20, value: 28, by: 102 };

describe("contentsOf", () => {
  // The sizes are those of the fields of an INT (4), a transaction ID (6) and a roll pointer (7)
  it.each<[string, RowLogRecord, [string, number][]]>([
    [
      "an insertion of a rebuild",
      { kind: "挿入 (作り直し)", row },
      [
        ["種類", 1],
        ["長さの部分の大きさ", 1],
        ["レコード", 21],
      ],
    ],
    [
      "an update that keeps the definition of the primary key",
      { kind: "更新 (作り直し)", row },
      [
        ["種類", 1],
        ["長さの部分の大きさ", 1],
        ["レコード", 21],
      ],
    ],
    [
      "an update that changes the definition of the primary key",
      { kind: "更新 (作り直し)", row, oldKey: { key: 20, value: 15, by: 90 } },
      [
        ["種類", 1],
        ["主キーの長さの部分の大きさ", 1],
        ["主キー", 21],
        ["長さの部分の大きさ", 1],
        ["レコード", 21],
      ],
    ],
    [
      "a deletion of a rebuild",
      { kind: "削除 (作り直し)", oldKey: { key: 20, by: 90 } },
      [
        ["種類", 1],
        ["主キーの長さの部分の大きさ", 1],
        ["主キー", 17],
      ],
    ],
    [
      "an insertion of an index creation",
      { kind: "挿入", key: 20, value: 28, by: 102 },
      [
        ["種類", 1],
        ["トランザクション ID", 6],
        ["長さの部分の大きさ", 1],
        ["レコード", 8],
      ],
    ],
    [
      "a deletion of an index creation",
      { kind: "削除", key: 20, value: 15 },
      [
        ["種類", 1],
        ["長さの部分の大きさ", 1],
        ["レコード", 8],
      ],
    ],
  ])("has the fields of %s in the order of the layout", (_, record, expected) => {
    // WHEN
    const fields = contentsOf(record);

    // THEN
    expect(fields.map(({ name, size }) => [name, size])).toEqual(expected);
  });

  it.each<[RowLogRecord, string]>([
    [{ kind: "挿入 (作り直し)", row }, "0x41"],
    [{ kind: "更新 (作り直し)", row }, "0x42"],
    [{ kind: "削除 (作り直し)", oldKey: row }, "0x43"],
    [{ kind: "挿入", ...row }, "0x61"],
    [{ kind: "削除", key: 20, value: 15 }, "0x62"],
  ])("starts with the byte of the kind (%o)", (record, byte) => {
    // WHEN
    const [kind] = contentsOf(record);

    // THEN
    expect(kind.value.split(" ")[0]).toBe(byte);
  });

  it("writes the transaction ID of the row before the change into the old primary key", () => {
    // WHEN
    const fields = contentsOf({ kind: "更新 (作り直し)", row, oldKey: { key: 20, value: 15, by: 90 } });

    // THEN
    expect(fields.map(({ value }) => value).slice(2)).toEqual([
      "c 15、id 20、トランザクション ID 90、ロールバックポインタ",
      "0 (可変長のカラムも、NULL を許すカラムも無い)",
      "id 20、トランザクション ID 102、ロールバックポインタ、c 28",
    ]);
  });
});
