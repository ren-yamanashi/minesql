import { describe, expect, it } from "vite-plus/test";
import type { SitePage } from "../site/pages.ts";
import type { GroupCount } from "../site/coverage-report.ts";
import { coverageLine, measuredFiles, pageFile, pagePath } from "./measures.ts";

const count = (group: string, covered: number): GroupCount => ({
  group,
  covered,
  uncovered: 1,
  parts: { shown: 10, later: 2, support: 0, omit: 4, unassigned: 3 },
});

describe("coverageLine", () => {
  it("writes the counts of a group after its name", () => {
    // GIVEN
    const group = count("002_connection", 34);

    // WHEN
    const result = coverageLine(group);

    // THEN
    expect(result).toBe(
      "002_connection: covered 34, uncovered 1, parts shown 10, later 2, support 0, omit 4, unassigned 3",
    );
  });
});

describe("pageFile and pagePath", () => {
  it.each([
    ["/", "pages/index.txt"],
    ["/acl", "pages/acl.txt"],
    ["/storage/page/reference/tablespace-page-spec", "pages/storage/page/reference/tablespace-page-spec.txt"],
  ])("keep the words of %s in %s", (path, expected) => {
    // GIVEN: input(string)
    const input: string = path;

    // WHEN
    const result = { file: pageFile(input), path: pagePath(pageFile(input)) };

    // THEN
    expect(result).toEqual({ file: expected, path });
  });

  it("finds no page for a file that keeps no page's words", () => {
    // GIVEN: input(string)
    const input = "coverage.txt";

    // WHEN
    const result = pagePath(input);

    // THEN
    expect(result).toBeUndefined();
  });
});

describe("measuredFiles", () => {
  it("makes the counts of the groups ordered by the characters of their names, the model of the diagrams, and the words of each page", () => {
    // GIVEN
    const groups = [count("errors", 22), count("README.md", 2), count("001_protocol", 42)];
    const diagrams = "model {\n  acl = container 'ACL'\n}\n";
    const pages: SitePage[] = [
      { path: "/", viewId: "index", title: "Overview" },
      { path: "/acl", viewId: "acl", title: "ACL", purpose: "役割" },
    ];

    // WHEN
    const result = measuredFiles(groups, diagrams, pages);

    // THEN
    expect([...result]).toEqual([
      [
        "coverage.txt",
        [
          "001_protocol: covered 42, uncovered 1, parts shown 10, later 2, support 0, omit 4, unassigned 3",
          "README.md: covered 2, uncovered 1, parts shown 10, later 2, support 0, omit 4, unassigned 3",
          "errors: covered 22, uncovered 1, parts shown 10, later 2, support 0, omit 4, unassigned 3",
          "",
        ].join("\n"),
      ],
      ["diagrams.txt", "model {\n  acl = container 'ACL'\n}\n"],
      ["pages/index.txt", "title: Overview\n"],
      ["pages/acl.txt", "title: ACL\npurpose: 役割\n"],
    ]);
  });
});
