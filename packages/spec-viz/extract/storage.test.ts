import { describe, expect, it } from "vite-plus/test";
import { partDescription, type StoragePart, storageParts } from "./storage.ts";

describe("storageParts", () => {
  it("仕様の節の番号付きの一覧を読む", () => {
    // GIVEN: input(string)
    const readme: string = [
      "# ストレージエンジン",
      "## 仕様",
      "読む順は次のとおり",
      "",
      "1. サーバーから見た境界: [001_boundary/](./001_boundary/README.md)",
      "2. B+Tree: [004_btree/](./004_btree/README.md)",
    ].join("\n");

    // GIVEN: output(StoragePart[])
    const expected: StoragePart[] = [
      { name: "サーバーから見た境界", dir: "001_boundary" },
      { name: "B+Tree", dir: "004_btree" },
    ];

    // WHEN
    const result = storageParts(readme);

    // THEN
    expect(result).toEqual(expected);
  });
});

describe("partDescription", () => {
  it("文書の一覧より前の段落と箇条書きを、入れ子を保った Markdown で返す", () => {
    // GIVEN: input(string)
    const readme: string = [
      "# 起動",
      "## 仕様",
      "",
      "起動の手順を書く ([redo](../005_redo/README.md) を参照)",
      "",
      "- 起動: 判定する",
      "  - 直す",
      "",
      "1. 論理モデル: [recovery.md](./recovery.md)",
      "   - 対応: [x](./x.md)",
    ].join("\n");

    // WHEN
    const result = partDescription(readme);

    // THEN
    expect(result).toBe("起動の手順を書く (redo を参照)\n- 起動: 判定する\n  - 直す");
  });

  it("節が文書の一覧から始まれば空を返す", () => {
    // WHEN
    // THEN
    expect(partDescription("# 境界\n## 仕様\n\n1. 論理モデル: [a.md](./a.md)")).toBe("");
  });
});
