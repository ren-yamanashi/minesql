import { describe, expect, it } from "vite-plus/test";
import { fileName, placeText, sourcePlace } from "./claim-sources.ts";

const blob = "https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9";

describe("sourcePlace", () => {
  it("reads the file and the lines of a link to the MySQL source on GitHub", () => {
    // WHEN
    const results = [
      sourcePlace(`${blob}/plugin/x/src/session.cc#L155-L162`),
      sourcePlace(`${blob}/plugin/x/src/session.h#L125`),
      sourcePlace(`${blob}/plugin/x/src/module_cache.cc`),
    ];

    // THEN
    expect(results).toEqual([
      { file: "plugin/x/src/session.cc", lines: [155, 162] },
      { file: "plugin/x/src/session.h", lines: [125, 125] },
      { file: "plugin/x/src/module_cache.cc" },
    ]);
  });

  it("is undefined for a link to another site or another repository", () => {
    // WHEN
    const results = [
      sourcePlace("https://dev.mysql.com/doc/refman/8.4/en/"),
      sourcePlace("https://github.com/mysql/mysql-shell/blob/aa46/a.cc#L1"),
      sourcePlace("../authentication.md"),
    ];

    // THEN
    expect(results).toEqual([undefined, undefined, undefined]);
  });
});

describe("placeText", () => {
  it("writes the file with its lines, one line alone, or the file alone", () => {
    // WHEN
    const results = [
      placeText({ file: "a/b.cc", lines: [1, 9] }),
      placeText({ file: "a/b.cc", lines: [4, 4] }),
      placeText({ file: "a/b.cc" }),
    ];

    // THEN
    expect(results).toEqual(["a/b.cc:1-9", "a/b.cc:4", "a/b.cc"]);
  });
});

describe("fileName", () => {
  it("takes the last part of the path", () => {
    // WHEN
    const results = [fileName("storage/innobase/include/lock0types.h"), fileName("CMakeLists.txt")];

    // THEN
    expect(results).toEqual(["lock0types.h", "CMakeLists.txt"]);
  });
});
