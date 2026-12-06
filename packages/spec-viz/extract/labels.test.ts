import { describe, expect, it } from "vite-plus/test";
import { comparableName, displayLabel, findByLabel } from "./labels.ts";

describe("comparableName", () => {
  it("drops notes in parentheses and line breaks", () => {
    // WHEN
    // THEN
    expect(comparableName("リクエストハンドラ (種別ごと)")).toBe("リクエストハンドラ");
    expect(comparableName("ディスパッチャ (Dispatcher)")).toBe("ディスパッチャ");
    expect(comparableName("内部セッション<br/>(実行ユーザーを持つ)")).toBe("内部セッション");
    expect(comparableName("開いたテーブル（統計）")).toBe("開いたテーブル");
  });

  it("keeps the words outside the parentheses", () => {
    // WHEN
    // THEN
    expect(comparableName("Expect スタック")).toBe("Expect スタック");
  });
});

describe("displayLabel", () => {
  it("turns line breaks into spaces", () => {
    // WHEN
    // THEN
    expect(displayLabel("内部セッション<br/>(実行ユーザーを持つ)")).toBe("内部セッション (実行ユーザーを持つ)");
    expect(displayLabel("内部セッション<br>(実行ユーザーを持つ)")).toBe("内部セッション (実行ユーザーを持つ)");
  });
});

describe("findByLabel", () => {
  const entries = [
    { name: "ディスパッチャ (Dispatcher)", description: "d" },
    { name: "リクエストハンドラ", description: "h" },
  ];

  it("returns the item whose name for comparing equals the label", () => {
    // WHEN
    // THEN
    expect(findByLabel(entries, "リクエストハンドラ (種別ごと)")?.description).toBe("h");
    expect(findByLabel(entries, "ディスパッチャ")?.description).toBe("d");
  });

  it("does not return an item matching only by prefix", () => {
    // WHEN
    // THEN
    expect(findByLabel(entries, "リクエスト")).toBeUndefined();
  });
});
