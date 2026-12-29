import { describe, expect, it } from "vite-plus/test";
import type { Box } from "../../map/view";
import { PANEL } from "../overview/map/nest";
import { CLEANER, files, SINGLE, SLOTS } from "./doublewrite-files";
import { arrows, DIRECTORY, PER_PAGE, placedFiles, threads } from "./doublewrite-figure";

const isInside = (inner: Box, outer: Box): boolean =>
  inner.x >= outer.x &&
  inner.y >= outer.y &&
  inner.x + inner.width <= outer.x + outer.width &&
  inner.y + inner.height <= outer.y + outer.height;

const isApart = (one: Box, other: Box): boolean =>
  one.x + one.width <= other.x ||
  other.x + other.width <= one.x ||
  one.y + one.height <= other.y ||
  other.y + other.height <= one.y;

/** The line an arrow goes down, and the two ends of it. */
const lineOf = (path: string): { x: number; from: number; to: number } => {
  const [x, from, to] = (path.match(/[\d.]+/g) ?? []).map(Number);
  return { x, from, to };
};

const arrowOf = (text: string) => {
  const arrow = arrows.find((one) => one.text === text);
  if (arrow === undefined) throw new Error(`no arrow: ${text}`);
  return lineOf(arrow.path);
};

const threadOf = (name: string): Box => {
  const thread = threads.find((one) => one.name === name);
  if (thread === undefined) throw new Error(`no thread: ${name}`);
  return thread.box;
};

describe("placedFiles", () => {
  it("has every file of the model in the directory, side by side in the order of the model", () => {
    // WHEN
    const boxes = placedFiles.map(({ box }) => box);

    // THEN
    expect(placedFiles.map(({ name }) => name)).toEqual(files.map(({ name }) => name));
    expect(isInside(DIRECTORY, { x: 0, y: 0, ...PANEL })).toBe(true);
    expect(boxes.filter((box) => !isInside(box, DIRECTORY))).toEqual([]);
    boxes.slice(1).forEach((box, at) => {
      expect(box.y).toBe(boxes[at].y);
      expect(box.x).toBeGreaterThan(boxes[at].x + boxes[at].width);
    });
  });

  it("draws every part as wide as its pages, at one width of a page for all the files", () => {
    // WHEN
    const regions = placedFiles.flatMap((file) => file.regions);

    // THEN
    regions.forEach(({ box, pages }) => expect(box.width).toBeCloseTo(pages * PER_PAGE));
  });

  it.each(placedFiles)("fills the strip of $name with its parts, one right after another", ({ strip, regions }) => {
    // WHEN
    const boxes = regions.map(({ box }) => box);
    const last = boxes[boxes.length - 1];

    // THEN
    expect(isInside(strip, DIRECTORY)).toBe(true);
    expect(boxes[0].x).toBeCloseTo(strip.x);
    expect(last.x + last.width).toBeCloseTo(strip.x + strip.width);
    boxes.slice(1).forEach((box, at) => expect(box.x).toBeCloseTo(boxes[at].x + boxes[at].width));
    boxes.forEach((box) => expect([box.y, box.height]).toEqual([strip.y, strip.height]));
  });
});

describe("threads", () => {
  it("has the two threads above the directory, inside the panel and clear of each other", () => {
    // WHEN
    const [cleaner, single] = [threadOf(CLEANER), threadOf(SINGLE.thread)];

    // THEN
    expect(threads).toHaveLength(2);
    expect(isApart(cleaner, single)).toBe(true);
    [cleaner, single].forEach((box) => {
      expect(isInside(box, { x: 0, y: 0, ...PANEL })).toBe(true);
      expect(box.y + box.height).toBeLessThan(DIRECTORY.y);
    });
  });
});

describe("arrows", () => {
  it.each(placedFiles)(
    "goes from the page cleaner to the file $name, clear of its slots",
    ({ box, regions, write }) => {
      // GIVEN
      const cleaner = threadOf(CLEANER);
      const slots = regions.filter(({ name }) => name === SLOTS).map((region) => region.box);

      // WHEN
      const { x, from, to } = arrowOf(write);

      // THEN
      expect(from).toBe(cleaner.y + cleaner.height);
      expect(x).toBeGreaterThan(cleaner.x);
      expect(x).toBeLessThan(cleaner.x + cleaner.width);
      expect(x).toBeGreaterThan(box.x);
      expect(x).toBeLessThan(box.x + box.width);
      expect(box.y - to).toBeGreaterThan(0);
      expect(box.y - to).toBeLessThan(5);
      expect(slots.filter((slot) => x >= slot.x)).toEqual([]);
    },
  );

  it("goes from the thread of the single-page flush into the slots", () => {
    // GIVEN
    const thread = threadOf(SINGLE.thread);
    const [slots] = placedFiles.flatMap(({ regions }) => regions.filter(({ name }) => name === SLOTS));

    // WHEN
    const { x, from, to } = arrowOf(SINGLE.write);

    // THEN
    expect(from).toBe(thread.y + thread.height);
    expect(x).toBeGreaterThan(Math.max(thread.x, slots.box.x));
    expect(x).toBeLessThan(Math.min(thread.x + thread.width, slots.box.x + slots.box.width));
    expect(slots.box.y - to).toBeGreaterThan(0);
    expect(slots.box.y - to).toBeLessThan(5);
  });

  it("has one arrow for each file and one for the slots, each with its text right of its line, above the directory", () => {
    // WHEN
    const lines = arrows.map(({ path }) => lineOf(path).x);

    // THEN
    expect(arrows).toHaveLength(files.length + 1);
    arrows.forEach(({ x, y }, at) => {
      expect(x).toBeGreaterThan(lines[at]);
      expect(y).toBeLessThan(DIRECTORY.y);
    });
  });
});
