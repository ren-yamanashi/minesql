import { describe, expect, it } from "vite-plus/test";
import { partDescription, storageParts } from "./storage.ts";

describe("storageParts", () => {
  it("reads the numbered list of the 仕様 section", () => {
    const readme = [
      "# ストレージエンジン",
      "## 仕様",
      "読む順は次のとおり",
      "",
      "1. サーバーから見た境界: [001_boundary/](./001_boundary/README.md)",
      "2. B+Tree: [004_btree/](./004_btree/README.md)",
    ].join("\n");
    expect(storageParts(readme)).toEqual([
      { name: "サーバーから見た境界", dir: "001_boundary" },
      { name: "B+Tree", dir: "004_btree" },
    ]);
  });
});

describe("partDescription", () => {
  it("returns the paragraphs and bullet lists before the list of documents as Markdown, nesting kept", () => {
    const readme = [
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
    expect(partDescription(readme)).toBe("起動の手順を書く (redo を参照)\n- 起動: 判定する\n  - 直す");
  });

  it("returns nothing when the section starts with the list of documents", () => {
    expect(partDescription("# 境界\n## 仕様\n\n1. 論理モデル: [a.md](./a.md)")).toBe("");
  });
});
