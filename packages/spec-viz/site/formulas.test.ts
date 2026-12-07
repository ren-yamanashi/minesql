import { describe, expect, it } from "vite-plus/test";
import { coverageSections } from "../extract/coverage-sections.ts";
import { formulaPieces, pageFormula, readFormula, writeFormula } from "./formulas.ts";

const response = "XOR(SHA256(password), SHA256(SHA256(SHA256(password)) + nonce))";
const cached = "SHA256(SHA256(password))";

describe("readFormula", () => {
  it("reads calls, sums and names, and writes them back as the specification writes them", () => {
    // WHEN
    const result = readFormula(response);

    // THEN
    expect(result?.kind).toBe("call");
    expect(result && writeFormula(result)).toBe(response);
  });

  it("reads none from text that is not a formula", () => {
    // WHEN
    const result = ["SHA256(password", "a +", "F(a b)", "a - b"].map(readFormula);

    // THEN
    expect(result).toEqual([undefined, undefined, undefined, undefined]);
  });
});

describe("formulaPieces", () => {
  it("writes the formula in pieces, the part written as the shared formula in a piece of its own", () => {
    // GIVEN
    const term = readFormula(response);

    // WHEN
    const result = term ? formulaPieces(term, cached) : [];

    // THEN
    expect(result).toEqual([
      { text: "XOR(SHA256(password), SHA256(", shared: false },
      { text: cached, shared: true },
      { text: " + nonce))", shared: false },
    ]);
  });
});

describe("pageFormula", () => {
  const markdown = (item: string) => ["# 題", "", "## 流れ", "", `- ${item}`, "- 別"].join("\n");
  const sectionOf = (item: string) => coverageSections(markdown(item), "m/a.md").sections[0];
  const texts = { title: "式", item: "`M`:", names: ["応答", "値"] as [string, string] };

  it("takes the item's two formulas, leaving out a code span of a bare name, and places them at the item", () => {
    // GIVEN
    const section = sectionOf(`\`M\`: 応答 \`${response}\` を値 (\`${cached}\`) と比べる`);

    // WHEN
    const result = section ? pageFormula(section, texts, 100) : undefined;

    // THEN
    expect(result).toMatchObject({
      id: "m/a.md#流れ (formula)",
      title: "式",
      at: 105,
      formulas: [
        { name: "応答", pieces: [{ shared: false }, { text: cached, shared: true }, { shared: false }] },
        { name: "値", pieces: [{ text: cached, shared: true }] },
      ],
    });
  });

  it("returns why it cannot: a second formula not in the first, and a name the item does not write", () => {
    // GIVEN
    const section = sectionOf(`\`M\`: 応答 \`${response}\` を値 (\`SHA1(password)\`) と比べる`);

    // WHEN
    const result = section ? pageFormula(section, { ...texts, names: ["応答", "キャッシュ"] }, 0) : undefined;

    // THEN
    expect(result).toEqual({
      errors: ["the item does not write キャッシュ", `SHA1(password) is not a part of ${response}`],
    });
  });

  it("returns why it cannot when no one item starts with the words or the item has no two formulas", () => {
    // GIVEN
    const section = sectionOf("`M`: 応答 `F(a)` を返す");

    // WHEN
    const result = section ? [pageFormula(section, { ...texts, item: "なし" }, 0), pageFormula(section, texts, 0)] : [];

    // THEN
    expect(result).toEqual([
      { errors: ["no one item starts with なし"] },
      { errors: ["the item does not have two formulas"] },
    ]);
  });
});
