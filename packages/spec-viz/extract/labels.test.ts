import { describe, expect, it } from "vite-plus/test";
import { comparableName, displayLabel, findByLabel } from "./labels.ts";

describe("comparableName", () => {
  it("drops parenthesized notes and line breaks", () => {
    expect(comparableName("リクエストハンドラ (種別ごと)")).toBe("リクエストハンドラ");
    expect(comparableName("ディスパッチャ (Dispatcher)")).toBe("ディスパッチャ");
    expect(comparableName("内部セッション<br/>(実行ユーザーを持つ)")).toBe("内部セッション");
    expect(comparableName("開いたテーブル（統計）")).toBe("開いたテーブル");
  });

  it("keeps the words that are not in parentheses", () => {
    expect(comparableName("Expect スタック")).toBe("Expect スタック");
  });
});

describe("displayLabel", () => {
  it("turns line breaks into spaces", () => {
    expect(displayLabel("内部セッション<br/>(実行ユーザーを持つ)")).toBe("内部セッション (実行ユーザーを持つ)");
    expect(displayLabel("内部セッション<br>(実行ユーザーを持つ)")).toBe("内部セッション (実行ユーザーを持つ)");
  });
});

describe("findByLabel", () => {
  const entries = [
    { name: "ディスパッチャ (Dispatcher)", description: "d" },
    { name: "リクエストハンドラ", description: "h" },
  ];

  it("finds the entry whose comparable name equals the label's", () => {
    expect(findByLabel(entries, "リクエストハンドラ (種別ごと)")?.description).toBe("h");
    expect(findByLabel(entries, "ディスパッチャ")?.description).toBe("d");
  });

  it("does not match by prefix", () => {
    expect(findByLabel(entries, "リクエスト")).toBeUndefined();
  });
});
