import { describe, expect, it } from "vite-plus/test";
import { documentClaims } from "../extract/claims.ts";
import { pageClaim, pageClaims } from "./claims.ts";

const link =
  "https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/src/session.cc#L1-L2";

const read = (lines: string[]) => {
  const claims = documentClaims(lines.join("\n"), "m/reference/a_spec.md");
  if (!claims) throw new Error("no claims");
  return claims;
};

const document = read([
  "## 論理モデルの主張とソースの対応",
  "",
  "前置き",
  "",
  "### [a.md](../a.md) より",
  "",
  "- `PLAIN` の主張",
  `  - [session.cc の f](${link})`,
  "",
  "### [b.md](../b.md) より",
  "",
  "- 主張 B",
  "",
  "### 表",
  "",
  "| a |",
  "| - |",
]);

const pages: Record<string, { path: string; title: string }> = { "m/a.md": { path: "/m/a", title: "A" } };

describe("pageClaims", () => {
  it("takes the section's paragraphs and the named subsections, each with the page of the document it names", () => {
    // GIVEN
    const named = ["m/reference/a_spec.md#論理モデルの主張とソースの対応", "m/reference/a_spec.md#a.md より"];

    // WHEN
    const result = pageClaims(document, "主張", named, (path) => pages[path]);

    // THEN
    if (!("claims" in result)) throw new Error(result.errors.join("\n"));
    expect(result.claims.title).toBe("主張");
    expect(result.claims.intro).toHaveLength(1);
    expect(result.claims.groups.map((group) => [group.id, group.page])).toEqual([
      ["m/reference/a_spec.md#a.md より", { path: "/m/a", title: "A" }],
    ]);
    expect(result.claims.texts).toEqual(["前置き", "`PLAIN` の主張", "session.cc の f"]);
  });

  it("leaves the paragraphs out when the section itself is not named, and the page out when no page shows the document", () => {
    // WHEN
    const result = pageClaims(document, "主張", ["m/reference/a_spec.md#b.md より"], () => undefined);

    // THEN
    if (!("claims" in result)) throw new Error(result.errors.join("\n"));
    expect(result.claims.intro).toEqual([]);
    expect(result.claims.groups.map((group) => "page" in group)).toEqual([false]);
    expect(result.claims.texts).toEqual(["主張 B"]);
  });

  it("lists a named section that is not of the claims, and the parts of a named subsection it cannot read", () => {
    // WHEN
    const result = pageClaims(
      document,
      "主張",
      ["m/reference/a_spec.md#表", "m/reference/a_spec.md#ない"],
      () => undefined,
    );

    // THEN
    expect(result).toEqual({
      errors: [
        "m/reference/a_spec.md#表: m/reference/a_spec.md:16: a table is not a bullet list of claims",
        "m/reference/a_spec.md#ない: not a section of m/reference/a_spec.md#論理モデルの主張とソースの対応",
      ],
    });
  });
});

describe("pageClaim", () => {
  it("looks for the words of the claim and of the lines under it without backticks, and for the places of its sources", () => {
    // GIVEN
    const claim = document.groups[0]?.claims[0];
    if (!claim) throw new Error("no claim");

    // WHEN
    const result = pageClaim(claim);

    // THEN
    expect(result.search).toBe("plain の主張\nsession.cc の f\nplugin/x/src/session.cc:1-2");
  });
});
