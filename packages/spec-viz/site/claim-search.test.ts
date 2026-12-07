import { describe, expect, it } from "vite-plus/test";
import { containsAll, filterClaims, queryWords, searchWords } from "./claim-search.ts";

describe("searchWords", () => {
  it("makes full-width letters and digits half-width, in lower case", () => {
    // WHEN
    const result = searchWords("ＳＨＡ２５６ と Plain");

    // THEN
    expect(result).toBe("sha256 と plain");
  });
});

describe("queryWords", () => {
  it("splits the query at half-width and full-width spaces, and gives none for blank input", () => {
    // WHEN
    const results = [queryWords("  PLAIN　キャッシュ "), queryWords(" 　")];

    // THEN
    expect(results).toEqual([["plain", "キャッシュ"], []]);
  });
});

describe("containsAll", () => {
  it("is true when the words of the claim contain every word, and for no word", () => {
    // WHEN
    const results = [
      containsAll("plain はキャッシュを見る", ["plain", "キャッシュ"]),
      containsAll("plain はキャッシュを見る", ["plain", "salt"]),
      containsAll("plain", []),
    ];

    // THEN
    expect(results).toEqual([true, false, true]);
  });
});

describe("filterClaims", () => {
  it("gives the indexes of the claims of each group that contain the words, and how many of all", () => {
    // GIVEN
    const groups = [{ claims: [{ search: "a b" }, { search: "c" }] }, { claims: [{ search: "b" }] }, { claims: [] }];

    // WHEN
    const results = [filterClaims(groups, "B"), filterClaims(groups, ""), filterClaims(groups, "z")];

    // THEN
    expect(results).toEqual([
      { shown: [[0], [0], []], count: 2, total: 3 },
      { shown: [[0, 1], [0], []], count: 3, total: 3 },
      { shown: [[], [], []], count: 0, total: 3 },
    ]);
  });
});
