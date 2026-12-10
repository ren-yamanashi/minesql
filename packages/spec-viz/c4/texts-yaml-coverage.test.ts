import { describe, expect, it } from "vite-plus/test";
import { coverageTexts } from "./texts-yaml-coverage.ts";

describe("coverageTexts", () => {
  it("reads the finished documents and how each section is shown", () => {
    // GIVEN: input(unknown)
    const value = {
      finished: ["m/a.md"],
      sections: {
        "m/a.md#構成": {
          drawn: ["m"],
          models: ["m/x.md"],
          read: ["a"],
          later: ["b"],
          support: ["c"],
          omit: ["e"],
          trim: ["d"],
        },
        "m/a.md#責務": { by: ["m/a.md#構成"] },
        "m/a.md#要件": { later: true },
        "m/a.md#MySQL との違い": { support: true },
        "m/a.md#参照": { omit: true },
      },
    };

    // WHEN
    const result = coverageTexts(value, "w");

    // THEN
    expect(result).toEqual(value);
  });

  it("throws for support: true with another key, and for support alone as a list", () => {
    // WHEN
    // THEN
    expect(() => coverageTexts({ sections: { a: { support: true, later: ["x"] } } }, "w")).toThrow(
      "w sections a: support: true stands alone",
    );
    expect(() => coverageTexts({ sections: { a: { support: ["x"] } } }, "w")).toThrow(
      "w sections a: give drawn or models, or by",
    );
  });

  it("throws for omit: true with another key, and for omit alone as a list", () => {
    // WHEN
    // THEN
    expect(() => coverageTexts({ sections: { a: { omit: true, drawn: ["x"] } } }, "w")).toThrow(
      "w sections a: omit: true stands alone",
    );
    expect(() => coverageTexts({ sections: { a: { omit: ["x"] } } }, "w")).toThrow(
      "w sections a: give drawn or models, or by",
    );
  });

  it("throws for a section shown in more than one way or in none, an unknown key, and later: true with another key", () => {
    // WHEN
    // THEN
    expect(() => coverageTexts({ sections: { a: { drawn: ["x"], by: ["y"] } } }, "w")).toThrow(
      "w sections a: give drawn or models, or by",
    );
    expect(() => coverageTexts({ sections: { a: { later: ["x"] } } }, "w")).toThrow(
      "w sections a: give drawn or models, or by",
    );
    expect(() => coverageTexts({ sections: { a: { references: true } } }, "w")).toThrow(
      "w sections a: unknown keys references",
    );
    expect(() => coverageTexts({ shown: {} }, "w")).toThrow("w: unknown keys shown");
    expect(() => coverageTexts({ sections: { a: { later: true, read: ["x"] } } }, "w")).toThrow(
      "w sections a: later: true stands alone",
    );
  });

  it("throws for trim as anything but a list, and with later: true", () => {
    // WHEN
    // THEN
    expect(() => coverageTexts({ sections: { a: { drawn: ["x"], trim: true } } }, "w")).toThrow(
      "w sections a trim: not a list",
    );
    expect(() => coverageTexts({ sections: { a: { later: true, trim: ["x"] } } }, "w")).toThrow(
      "w sections a: later: true stands alone",
    );
  });

  it("reads the words reword leaves out of each part and those it writes as other words", () => {
    // GIVEN
    const reword = { 既定は: ["MySQL と同じ", { "MineSQL も": "MineSQL は" }, { "(MySQL は b)": "" }] };

    // WHEN
    const result = coverageTexts({ sections: { a: { drawn: ["x"], reword } } }, "w");

    // THEN
    expect(result.sections["a"]?.reword).toEqual({
      既定は: [
        { words: "MySQL と同じ" },
        { words: "MineSQL も", with: "MineSQL は" },
        { words: "(MySQL は b)", with: "" },
      ],
    });
  });

  it("throws for reword as anything but a mapping of lists of words or of words with those written for them, without code", () => {
    // GIVEN
    const reword = (value: unknown) => () => coverageTexts({ sections: { a: { drawn: ["x"], reword: value } } }, "w");

    // WHEN
    // THEN
    expect(reword(["x"])).toThrow("w sections a reword: not a mapping");
    expect(reword({})).toThrow("w sections a reword: an empty mapping");
    expect(reword({ x: "y" })).toThrow("w sections a reword x: not a list");
    expect(reword({ x: [] })).toThrow("w sections a reword x: an empty list");
    const neither = "neither words nor words with those written for them";
    expect(reword({ x: [{ y: null }] })).toThrow(`w sections a reword x 0: ${neither}`);
    expect(reword({ x: ["y", { y: "z", v: "w" }] })).toThrow(`w sections a reword x 1: ${neither}`);
    expect(reword({ x: [""] })).toThrow("w sections a reword x 0: no words");
    expect(reword({ x: [{ y: "`z`" }] })).toThrow("w sections a reword x 0: a code span in the words written for them");
    expect(() => coverageTexts({ sections: { a: { later: true, reword: { x: ["y"] } } } }, "w")).toThrow(
      "w sections a: later: true stands alone",
    );
  });

  it("throws for an empty list of drawings, models, sections, read parts, parts left for later, of support, omitted or trimmed", () => {
    // GIVEN
    const keys = ["drawn", "models", "by", "read", "later", "support", "omit", "trim"];

    // WHEN
    const thrown = keys.map((key) => () => coverageTexts({ sections: { a: { by: ["y"], [key]: [] } } }, "w"));

    // THEN
    thrown.forEach((run, index) => expect(run).toThrow(`w sections a ${keys[index]}: an empty list`));
  });
});
