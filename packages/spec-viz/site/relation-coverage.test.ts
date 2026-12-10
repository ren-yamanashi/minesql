import { beforeAll, describe, expect, it } from "vite-plus/test";
import type { RelationSpec } from "../extract/relation-spec.ts";
import { coverageErrors } from "./relation-coverage.ts";
import { relationDocuments, relationFixture } from "./relation-fixture.test-helper.ts";

const readme = "001_protocol/README.md";
const x = "001_protocol/x.md";
const flow = "001_protocol/flow.md";
const where = "relations/protocol";

/** The sections of the documents below their titles, but those the site does not show. */
const sections = [
  `${readme}#読み方`,
  ...["主な特徴", "違い", "解釈", "通知", "層", "フレーム", "例", "型", "概要"].map((title) => `${x}#${title}`),
  ...["全体像", "1. 接続", "2. 実行", "SQL", "行の値", "規則"].map((title) => `${flow}#${title}`),
];

let spec: RelationSpec;
beforeAll(async () => {
  spec = await relationFixture();
});

describe("coverageErrors", () => {
  it("returns nothing when the page shows every section but the titles and the sections the site does not show", () => {
    // WHEN
    const result = coverageErrors(spec, {}, sections, where);

    // THEN
    expect(result).toEqual([]);
  });

  it("names each section the page neither shows nor lists as unshown", () => {
    // GIVEN
    const shown = sections.filter((id) => id !== `${x}#解釈` && id !== `${readme}#読み方`);

    // WHEN
    const result = coverageErrors(spec, { [`${readme}#読み方`]: "読む順" }, shown, where);

    // THEN
    expect(result).toEqual([`${where}: the page does not show ${x}#解釈`]);
  });

  it("does not require the subsections of a section headed 参考資料", async () => {
    // GIVEN
    const documents = { ...relationDocuments, [flow]: `${relationDocuments[flow] ?? ""}### 論文\n- 論文\n` };
    const input = await relationFixture(documents);

    // WHEN
    const result = coverageErrors(input, {}, sections, where);

    // THEN
    expect(input.shown.flatMap((document) => document.sections).map(({ id }) => id)).toContain(`${flow}#論文`);
    expect(result).toEqual([]);
  });

  it("names a section listed as unshown that the page shows, and one the specification does not have", () => {
    // GIVEN
    const unshown = { [`${flow}#規則`]: "a", [`${flow}#手順`]: "b" };

    // WHEN
    const result = coverageErrors(spec, unshown, sections, where);

    // THEN
    expect(result).toEqual([
      `${where} unshown: the page shows ${flow}#規則`,
      `${where} unshown: ${flow}#手順 is not a section of the specification`,
    ]);
  });
});
