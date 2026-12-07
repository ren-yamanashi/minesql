import { describe, expect, it } from "vite-plus/test";
import { comparableName, displayLabel, findByLabel, labelText } from "./labels.ts";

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

describe("labelText", () => {
  it("turns the entities mermaid keeps as its markers and the characters it escapes back into the characters", () => {
    // GIVEN: input(labels as mermaid's parser gives them for `0 #60;#62; 子`, `#nbsp;`, `#amp;` and `a < b & c`)
    const labels = ["0 ﬂ°°60¶ßﬂ°°62¶ß 子", "x ﬂ°nbsp¶ß y ﬂ°amp¶ß z", "a &lt; b &amp; c &gt; d", "判定<br/>する"];

    // WHEN
    const result = labels.map(labelText);

    // THEN
    expect(result).toEqual(["0 <> 子", "x   y & z", "a < b & c > d", "判定<br/>する"]);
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
