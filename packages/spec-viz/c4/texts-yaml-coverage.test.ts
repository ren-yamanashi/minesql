import { describe, expect, it } from "vite-plus/test";
import { coverageTexts } from "./texts-yaml-coverage.ts";

describe("coverageTexts", () => {
  it("reads the finished documents and how each section is shown", () => {
    // GIVEN: input(unknown)
    const value = {
      finished: ["m/a.md"],
      sections: {
        "m/a.md#構成": { drawn: ["m"], models: ["m/x.md"], read: ["a"], later: ["b"] },
        "m/a.md#責務": { by: ["m/a.md#構成"] },
        "m/a.md#参考資料": { references: true },
        "m/a.md#論理モデルの主張とソースの対応": { claims: true },
        "m/a.md#要件": { later: true },
      },
    };

    // WHEN
    const result = coverageTexts(value, "w");

    // THEN
    expect(result).toEqual(value);
  });

  it("throws for a section shown in more than one way or in none, references or claims not true, an unknown key, and later: true with another key", () => {
    // WHEN
    // THEN
    expect(() => coverageTexts({ sections: { a: { drawn: ["x"], by: ["y"] } } }, "w")).toThrow(
      "w sections a: give drawn or models, by, references, or claims",
    );
    expect(() => coverageTexts({ sections: { a: { references: true, claims: true } } }, "w")).toThrow(
      "w sections a: give drawn or models, by, references, or claims",
    );
    expect(() => coverageTexts({ sections: { a: { later: ["x"] } } }, "w")).toThrow(
      "w sections a: give drawn or models, by, references, or claims",
    );
    expect(() => coverageTexts({ sections: { a: { references: "yes" } } }, "w")).toThrow(
      "w sections a references: not true",
    );
    expect(() => coverageTexts({ sections: { a: { claims: "yes" } } }, "w")).toThrow("w sections a claims: not true");
    expect(() => coverageTexts({ shown: {} }, "w")).toThrow("w: unknown keys shown");
    expect(() => coverageTexts({ sections: { a: { later: true, read: ["x"] } } }, "w")).toThrow(
      "w sections a: later: true stands alone",
    );
  });

  it("throws for an empty list of drawings, models, sections, read parts or parts left for later", () => {
    // GIVEN
    const keys = ["drawn", "models", "by", "read", "later"];

    // WHEN
    const thrown = keys.map((key) => () => coverageTexts({ sections: { a: { references: true, [key]: [] } } }, "w"));

    // THEN
    thrown.forEach((run, index) => expect(run).toThrow(`w sections a ${keys[index]}: an empty list`));
  });
});
