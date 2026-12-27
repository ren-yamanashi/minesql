import { describe, expect, it } from "vite-plus/test";
import { findRules } from "./find";

const idsOf = (query: string): string[] => findRules(query).map(({ rule }) => rule.id);

describe("findRules", () => {
  it("規則に出てくる数で見つける", () => {
    // WHEN
    const found = idsOf("8126");

    // THEN
    expect(found).toContain("record-max-fixed");
  });

  it("規則に出てくる語で見つけ、その規則を使う疑問も返す", () => {
    // WHEN
    const found = findRules("照合順序").find(({ rule }) => rule.id === "column-compare");

    // THEN
    expect(found?.questions.map(({ id }) => id)).toEqual(["key-order"]);
  });

  it("語を空白で区切ると、すべての語を含む規則だけを返す", () => {
    // WHEN
    const found = idsOf("マージ 閾値");

    // THEN
    expect(found).toContain("merge-threshold-fixed");
    expect(found).not.toContain("merge-left");
  });

  it("全角と半角、大文字と小文字を区別しない", () => {
    // WHEN
    const found = idsOf("ｖａｒｃｈａｒ");

    // THEN
    expect(found).toEqual(idsOf("VARCHAR"));
    expect(found).not.toEqual([]);
  });

  it.each(["because", "cases", "acquire", "yes"])("画面に出ないモデルの中の名前 %s では見つけない", (name) => {
    // WHEN
    const found = idsOf(name);

    // THEN
    expect(found).toEqual([]);
  });

  it("空白だけなら何も返さない", () => {
    // WHEN
    const found = findRules("  ");

    // THEN
    expect(found).toEqual([]);
  });
});
