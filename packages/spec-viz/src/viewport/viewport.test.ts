import { readdirSync, readFileSync } from "node:fs";
import { describe, expect, it } from "vite-plus/test";
import { type Viewport, viewportAt, viewportStarts } from "./viewport.ts";

const stylesDir = new URL("../styles/", import.meta.url);

/**
 * The files of styles/ that may switch the layout with the screen's width: the tokens, and the parts laid side by side.
 * The frame's drawer switches it in the stylesheet of its shared part (drawerSheet).
 */
const widthSwitches = ["viewport.css", "beside.css"];
const drawerSheet = new URL("../ui/drawer.css", import.meta.url);
/** The files of the tokens, where the sizes are written in px. */
const tokenFiles = ["base.css", "colors.css", "viewport.css", "focus.css"];
/** The most px values each other style sheet may write; the sizes added since are tokens. */
const pxCeilings: Record<string, number> = {
  "chrome.css": 25,
  "flows.css": 42,
  "layouts.css": 30,
  "page.css": 24,
  "relation-steps.css": 6,
  "relation.css": 51,
  "stage-rows.css": 31,
  "stage.css": 35,
  "tooltip.css": 13,
  "transition.css": 0,
};

const withoutComments = (css: string) => css.replace(/\/\*[\s\S]*?\*\//g, "");

/** The widths of the `@media` that test the screen's width. */
function mediaWidths(css: string): number[] {
  return [...withoutComments(css).matchAll(/@media[^{]*/g)].flatMap(([query]) =>
    [...query.matchAll(/width\s*[<>]=?\s*([\d.]+)px/g)].map(([, width]) => Number(width)),
  );
}

/** The px values outside the `@media` queries. */
function pxValues(css: string): string[] {
  return withoutComments(css)
    .split("\n")
    .filter((line) => !line.includes("@media"))
    .flatMap((line) => line.match(/\b[\d.]+px\b/g) ?? []);
}

const styleSheets = () =>
  readdirSync(stylesDir)
    .filter((file) => file.endsWith(".css"))
    .map((file) => ({ file, css: readFileSync(new URL(file, stylesDir), "utf8") }));

describe("viewportAt", () => {
  it.each<[number, Viewport]>([
    [0, "narrow"],
    [viewportStarts.medium - 1, "narrow"],
    [viewportStarts.medium, "medium"],
    [viewportStarts.wide - 1, "medium"],
    [viewportStarts.wide, "wide"],
    [1440, "wide"],
  ])("puts the width %i in the %s range", (width, expected) => {
    // GIVEN: input(number)
    const input: number = width;

    // WHEN
    const result = viewportAt(input);

    // THEN
    expect(result).toBe(expected);
  });
});

describe("the @media of the screen's width", () => {
  it("are written only in the switch of the tokens, the CSS of the frame and the parts laid side by side", () => {
    // GIVEN
    const sheets = styleSheets().filter(({ file }) => !widthSwitches.includes(file));

    // WHEN
    const found = sheets.filter(({ css }) => mediaWidths(css).length > 0).map(({ file }) => file);

    // THEN
    expect(found).toEqual([]);
  });

  it("use only the widths of viewportStarts", () => {
    // GIVEN
    const starts: number[] = Object.values(viewportStarts);

    // WHEN
    const widths = [...styleSheets(), { css: readFileSync(drawerSheet, "utf8") }].flatMap(({ css }) =>
      mediaWidths(css),
    );

    // THEN
    expect(widths.length).toBeGreaterThan(0);
    expect(widths.filter((width) => !starts.includes(width))).toEqual([]);
  });
});

describe("the px values outside the files of the tokens", () => {
  it("stay within the ceiling of each file, and are not written in a new file without one", () => {
    // GIVEN
    const sheets = styleSheets().filter(({ file }) => !tokenFiles.includes(file));

    // WHEN
    const over = sheets
      .map(({ file, css }) => ({ file, count: pxValues(css).length, ceiling: pxCeilings[file] ?? 0 }))
      .filter(({ count, ceiling }) => count > ceiling);

    // THEN
    expect(over).toEqual([]);
  });
});

describe("mediaWidths and pxValues", () => {
  it("list the widths of the @media, and the px values outside the @media and the comments", () => {
    // GIVEN: input(string)
    const css = ["/* 8px */", "@media (width < 640px) {", "  .a { margin: 4px 0.5rem; }", "}"].join("\n");

    // WHEN
    const result = { widths: mediaWidths(css), px: pxValues(css) };

    // THEN
    expect(result).toEqual({ widths: [640], px: ["4px"] });
  });
});
