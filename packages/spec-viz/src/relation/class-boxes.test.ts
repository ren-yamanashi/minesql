import { JSDOM } from "jsdom";
import { describe, expect, it } from "vite-plus/test";
import { roundClassBoxes } from "./class-boxes.ts";

function drawn(d: string) {
  const { window } = new JSDOM(
    [
      '<svg xmlns="http://www.w3.org/2000/svg">',
      '<g class="node"><g class="outer-path">',
      `<path d="${d}"></path><path d="M0 0 C1 1, 2 2, 3 3"></path>`,
      "</g></g>",
      "</svg>",
    ].join(""),
  );
  const svg = window.document.querySelector("svg");
  if (!svg) throw new Error("no svg");
  return svg;
}

describe("roundClassBoxes", () => {
  it("puts a rectangle with rounded corners over the bounds of the straight box of a class, once", () => {
    // GIVEN
    const svg = drawn("M-145.5 -78 L145.5 -78 L145.5 78 L-145.5 78");

    // WHEN
    roundClassBoxes(svg);
    roundClassBoxes(svg);

    // THEN
    const boxes = [...svg.querySelectorAll(".class-box")];
    expect(boxes.map((box) => ["x", "y", "width", "height", "rx"].map((name) => box.getAttribute(name)))).toEqual([
      ["-145.5", "-78", "291", "156", "6"],
    ]);
    expect(boxes[0]?.parentElement?.firstElementChild).toBe(boxes[0]);
  });

  it("leaves a box drawn with curves as it is", () => {
    // GIVEN
    const svg = drawn("M0 0 C1 1, 2 2, 3 3");

    // WHEN
    roundClassBoxes(svg);

    // THEN
    expect(svg.querySelectorAll(".class-box")).toHaveLength(0);
  });
});
