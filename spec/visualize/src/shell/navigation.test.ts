import { describe, expect, it } from "vite-plus/test";
import { navigationOf, tabsOf } from "./navigation";

const overview = { name: "overview", title: "Overview", question: "", order: 1, module: "a" };
const first = { name: "first", title: "First", question: "", order: 2, module: "a", group: "Simulation" };
const second = { name: "second", title: "Second", question: "", order: 3, module: "a", group: "Simulation" };
const questions = { name: "questions", title: "Questions", question: "", order: 4, module: "a" };
const unlisted = { name: "unlisted", title: "Unlisted", question: "", module: "a" };
const pages = [overview, first, second, questions, unlisted];

describe("navigationOf", () => {
  it("makes one item of a group, which leads to the first page of the group", () => {
    // GIVEN
    const current = overview;

    // WHEN
    const items = navigationOf(pages, current);

    // THEN
    expect(items).toEqual([
      { label: "Overview", page: overview, isCurrent: true },
      { label: "Simulation", page: first, isCurrent: false },
      { label: "Questions", page: questions, isCurrent: false },
    ]);
  });

  it("shows the item of a group as the current one on every page of the group", () => {
    // GIVEN
    const current = second;

    // WHEN
    const items = navigationOf(pages, current);

    // THEN
    expect(items.filter(({ isCurrent }) => isCurrent).map(({ label }) => label)).toEqual(["Simulation"]);
  });

  it("shows no item as the current one on a page that is reached by links only", () => {
    // GIVEN
    const current = unlisted;

    // WHEN
    const items = navigationOf(pages, current);

    // THEN
    expect(items.some(({ isCurrent }) => isCurrent)).toBe(false);
  });

  it("keeps the groups of two modules apart", () => {
    // GIVEN
    const other = { ...second, module: "b" };

    // WHEN
    const items = navigationOf([first, other], first);

    // THEN
    expect(items.map(({ page, isCurrent }) => [page, isCurrent])).toEqual([
      [first, true],
      [other, false],
    ]);
  });
});

describe("tabsOf", () => {
  it("gives the pages of the group of the current page", () => {
    // GIVEN
    const current = second;

    // WHEN
    const tabs = tabsOf(pages, current);

    // THEN
    expect(tabs).toEqual([first, second]);
  });

  it("gives no tabs on a page without a group", () => {
    // GIVEN
    const current = overview;

    // WHEN
    const tabs = tabsOf(pages, current);

    // THEN
    expect(tabs).toEqual([]);
  });

  it("gives no tabs when the group has one page in the module", () => {
    // GIVEN
    const other = { ...second, module: "b" };

    // WHEN
    const tabs = tabsOf([overview, first, other], first);

    // THEN
    expect(tabs).toEqual([]);
  });

  it("leaves out a page of the group that is reached by links only", () => {
    // GIVEN
    const linked = { name: "linked", title: "Linked", question: "", module: "a", group: "Simulation" };

    // WHEN
    const tabs = tabsOf([...pages, linked], first);

    // THEN
    expect(tabs).toEqual([first, second]);
  });

  it("gives no tabs when there is no current page", () => {
    // GIVEN
    const current = undefined;

    // WHEN
    const tabs = tabsOf(pages, current);

    // THEN
    expect(tabs).toEqual([]);
  });
});
