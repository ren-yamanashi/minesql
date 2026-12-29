import { describe, expect, it } from "vite-plus/test";
import { itemsOf, needsCheck, pagesNaming, problemsOf } from "./check-coverage";

describe("itemsOf", () => {
  it("names every item of the collections that a page shows", () => {
    // GIVEN
    const model = {
      module: { name: "B+Tree" },
      rules: { "search-mode": {}, "merge-threshold": {} },
      flows: { insert: {} },
      references: { refman: {} },
      excluded: { headings: {} },
    };

    // WHEN
    const items = itemsOf(model);

    // THEN
    expect(items).toEqual(["rules.search-mode", "rules.merge-threshold", "flows.insert"]);
  });
});

describe("problemsOf", () => {
  const pages = ["operate", "questions"];

  it("finds nothing when every item has a row with pages of the site or with a reason", () => {
    // GIVEN
    const rows = { "rules.a": { pages: ["operate", "questions"] }, "rules.b": { reason: "r" } };

    // WHEN
    const problems = problemsOf(["rules.a", "rules.b"], rows, pages);

    // THEN
    expect(problems).toEqual([]);
  });

  it("finds an item without a row, and a row of an item that the model does not have", () => {
    // GIVEN
    const rows = { "rules.gone": { reason: "r" } };

    // WHEN
    const problems = problemsOf(["rules.a"], rows, pages);

    // THEN
    expect(problems).toEqual(["rules.a has no row", "rules.gone has a row, but the model has no such item"]);
  });

  it("finds a row that states neither or both, an empty one, an unknown page and an unknown field", () => {
    // GIVEN
    const rows = {
      "rules.neither": {},
      "rules.both": { pages: ["operate"], reason: "r" },
      "rules.no-page": { pages: [] },
      "rules.no-reason": { reason: " " },
      "rules.unknown-page": { pages: ["operate", "rules-of-thumb"] },
      "rules.unknown-field": { page: "operate" },
      "rules.no-row": null,
    };

    // WHEN
    const problems = problemsOf(Object.keys(rows), rows, pages);

    // THEN
    expect(problems).toEqual([
      "rules.neither needs either pages or a reason, and not both",
      "rules.both needs either pages or a reason, and not both",
      "rules.no-page names no page",
      "rules.no-reason has an empty reason",
      "rules.unknown-page names rules-of-thumb, which is not a page that a row can name",
      "rules.unknown-field has the unknown field page",
      "rules.no-row has no pages and no reason",
    ]);
  });
});

describe("needsCheck", () => {
  it("checks a module that has a page that a row can name, with or without a table", () => {
    // GIVEN
    const pages = ["operate"];

    // WHEN
    const checked = [needsCheck(pages, false), needsCheck(pages, true)];

    // THEN
    expect(checked).toEqual([true, true]);
  });

  it("checks a module without such a page only when it has a table", () => {
    // GIVEN
    const pages: string[] = [];

    // WHEN
    const checked = [needsCheck(pages, false), needsCheck(pages, true)];

    // THEN
    expect(checked).toEqual([false, true]);
  });
});

describe("pagesNaming", () => {
  it("names the pages whose code writes the ID of the item as a whole string", () => {
    // GIVEN
    const codeOf = {
      operate: `visits("insert", 'split.point')`,
      questions: 'const rule = "split.point.left";',
      overview: "const name = `split.point`;",
    };

    // WHEN
    const pages = pagesNaming("rules.split.point", codeOf);

    // THEN
    expect(pages).toEqual(["operate", "overview"]);
  });
});
