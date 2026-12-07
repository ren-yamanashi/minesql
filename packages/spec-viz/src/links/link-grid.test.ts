import { describe, expect, it } from "vite-plus/test";
import { linkLayout } from "../../site/link-layout.ts";
import type { PageLinks } from "../../site/links.ts";
import type { UiTexts } from "../../site/ui-texts.ts";
import { chosenText, gridRows, itemKey, linePath, linksText, lit } from "./link-grid.ts";

const words: UiTexts["links"] = {
  diagram: "Drawing",
  hint: "",
  lines: "Lines",
  line: "{left} and {right}",
  labelled: "{left} and {right}: {label}",
  alone: "Alone",
  chosen: "{name} is joined to {others}",
  separator: ", ",
};

const layout = linkLayout({
  left: {
    items: [
      {
        name: "box",
        items: [
          { name: "整数", items: [] },
          { name: "文字列", items: [] },
        ],
      },
    ],
  },
  right: {
    items: [
      { name: "`INT`", items: [] },
      { name: "`VARCHAR`", items: [] },
      { name: "`TEXT`", items: [] },
    ],
  },
  lines: [
    { left: "整数", right: "`INT`" },
    { left: "文字列", right: "`VARCHAR`" },
    { left: "文字列", right: "`TEXT`" },
  ],
});
const links: PageLinks = {
  ...layout,
  id: "m/x.md",
  title: "型",
  at: 0,
  titles: {},
  lines: layout.lines.map((line, index) => (index === 0 ? { ...line, label: "上限は `INT`" } : line)),
};

describe("gridRows", () => {
  it("gives a label a row of its own below its line on a narrow screen, inside the box of the line's item", () => {
    // WHEN
    const wide = gridRows(links, false);
    const narrow = gridRows(links, true);

    // THEN
    expect([wide.count, wide.start(2), wide.label(1), wide.item(layout.items[0]!)]).toEqual([4, 3, 2, "1 / 4"]);
    expect([narrow.count, narrow.start(2), narrow.label(1), narrow.item(layout.items[0]!)]).toEqual([5, 4, 3, "1 / 5"]);
  });
});

describe("lit", () => {
  it("lights the lines of the chosen item and the items at their other ends", () => {
    // WHEN
    const result = lit(links, itemKey("left", "文字列"));

    // THEN
    expect([...result.lines].map((line) => line.right)).toEqual(["`VARCHAR`", "`TEXT`"]);
    expect([...result.items].sort()).toEqual(
      [itemKey("left", "文字列"), itemKey("right", "`VARCHAR`"), itemKey("right", "`TEXT`")].sort(),
    );
    expect(lit(links, undefined).items.size).toBe(0);
  });
});

describe("chosenText", () => {
  it("reads the chosen item and the other ends of its lines without the backticks of code", () => {
    // WHEN
    const result = [itemKey("left", "文字列"), itemKey("right", "`INT`"), undefined].map((key) =>
      chosenText(links, key, words),
    );

    // THEN
    expect(result).toEqual(["文字列 is joined to VARCHAR, TEXT", "INT is joined to 整数", ""]);
  });
});

describe("linksText", () => {
  it("lists the lines with their labels, then the items no line joins but boxes", () => {
    // GIVEN
    const alone = {
      ...links,
      items: links.items.map((item) => (item.name === "`TEXT`" ? { ...item, linked: false } : item)),
    };

    // WHEN
    const result = linksText(alone, words).map((group) => [group.heading, group.items.map((item) => item.text)]);

    // THEN
    expect(result).toEqual([
      ["Lines", ["整数 and INT: 上限は INT", "文字列 and VARCHAR", "文字列 and TEXT"]],
      ["Alone", ["TEXT"]],
    ]);
  });
});

describe("linePath", () => {
  it("draws a line along a row straight, and one across rows as a curve between its ends", () => {
    // WHEN
    const along = linePath({ x: 10, y: 20 }, { x: 110, y: 20.2 });
    const across = linePath({ x: 10, y: 20 }, { x: 110, y: 80 });

    // THEN
    expect(along).toBe("M 10 20 H 110");
    expect(across).toBe("M 10 20 C 60 20, 60 80, 110 80");
  });
});
