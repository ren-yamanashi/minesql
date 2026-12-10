import { describe, expect, it } from "vite-plus/test";
import type { SectionPart } from "../extract/section-parts.ts";
import { omitErrors } from "./omit-coverage.ts";

const link: SectionPart = { kind: "item", text: "参照:" };
const note: SectionPart = { kind: "item", text: "goyacc は" };
const table: SectionPart = { kind: "table", text: "m/a.md#節" };

describe("omitErrors", () => {
  it("lists a part also named by another key, by each key, and a part the page shows, by the way", () => {
    // GIVEN
    const others = { later: new Set([link]), trim: new Set([link]), read: new Set<SectionPart>() };
    const ways = new Map<SectionPart, string>([
      [note, "notes"],
      [table, "table m/a.md#節"],
    ]);

    // WHEN
    const result = omitErrors(
      [link, note, table],
      others,
      (part) => ways.get(part),
      (part) => `at omit: ${part.text}`,
    );

    // THEN
    expect(result).toEqual([
      "at omit: 参照: is also in later",
      "at omit: 参照: is also in trim",
      "at omit: goyacc は is shown by notes",
      "at omit: m/a.md#節 is shown by table m/a.md#節",
    ]);
  });

  it("finds nothing for a part no other key names and the page does not show", () => {
    // WHEN
    const result = omitErrors(
      [link],
      { later: new Set<SectionPart>() },
      () => undefined,
      (part) => part.text,
    );

    // THEN
    expect(result).toEqual([]);
  });
});
