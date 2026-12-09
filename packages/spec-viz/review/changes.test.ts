import { describe, expect, it } from "vite-plus/test";
import { lineChanges, measureChanges } from "./changes.ts";

describe("lineChanges", () => {
  it.each<[string, string[], string[], { added: number; removed: number }]>([
    ["the same lines", ["a", "b"], ["a", "b"], { added: 0, removed: 0 }],
    ["a line changed in the middle", ["a", "b", "c"], ["a", "x", "c"], { added: 1, removed: 1 }],
    ["lines added at both ends", ["b"], ["a", "b", "c"], { added: 2, removed: 0 }],
    ["a line moved after another", ["a", "b", "c"], ["b", "c", "a"], { added: 1, removed: 1 }],
    ["every line replaced", ["a", "b"], ["x", "y", "z"], { added: 3, removed: 2 }],
  ])("counts %s", (_, before, after, expected) => {
    // GIVEN: input(string[])
    const input = { before, after };

    // WHEN
    const result = lineChanges(input.before, input.after);

    // THEN
    expect(result).toEqual(expected);
  });
});

describe("measureChanges", () => {
  it("names each group whose counts changed, then each page whose words changed or that only one side has", () => {
    // GIVEN
    const base = new Map([
      ["coverage.txt", "a: covered 1\nb: covered 2\nc: covered 3\n"],
      ["pages/index.txt", "title: Overview\n"],
      ["pages/acl.txt", "title: ACL\npurpose: 役割\nlabel: はい\n"],
      ["pages/gone.txt", "title: Gone\n"],
    ]);
    const head = new Map([
      ["coverage.txt", "a: covered 1\nb: covered 5\nd: covered 4\n"],
      ["pages/index.txt", "title: Overview\n"],
      ["pages/acl.txt", "title: ACL\npurpose: 新しい役割\nlabel: はい\nlabel: いいえ\n"],
      ["pages/new.txt", "title: New\n"],
    ]);

    // WHEN
    const result = measureChanges(base, head);

    // THEN
    expect(result).toEqual([
      "coverage b: covered 2 → covered 5",
      "coverage d: not counted → covered 4",
      "coverage c: covered 3 → not counted",
      "page /acl: 2 lines added, 1 line removed",
      "page /new: not in the merge base",
      "page /gone: not in the working tree",
    ]);
  });

  it("names a measure that is not a page by its file, with how many of its lines were added and removed", () => {
    // GIVEN
    const base = new Map([
      ["coverage.txt", "a: covered 1\n"],
      ["diagrams.txt", "model {\n  conn = container '接続' {\n    description '受け付ける'\n  }\n}\n"],
    ]);
    const head = new Map([
      ["coverage.txt", "a: covered 1\n"],
      ["diagrams.txt", "model {\n  conn = container '接続' {\n    description '受け付けて認証する'\n  }\n}\n"],
    ]);

    // WHEN
    const result = measureChanges(base, head);

    // THEN
    expect(result).toEqual(["diagrams.txt: 1 line added, 1 line removed"]);
  });

  it("finds no change between measures that are the same", () => {
    // GIVEN
    const measures = new Map([
      ["coverage.txt", "a: covered 1\n"],
      ["pages/index.txt", "title: Overview\n"],
    ]);

    // WHEN
    const result = measureChanges(measures, new Map(measures));

    // THEN
    expect(result).toEqual([]);
  });
});
