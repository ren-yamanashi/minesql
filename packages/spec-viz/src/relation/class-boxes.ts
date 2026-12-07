/** The radius of the corners of the elements of the diagrams of the parts (LikeC4's), in the SVG's units. */
const cornerRadius = 6;

/** The left, top, right and bottom of a path of straight lines (`M x y L x y …`): undefined for any other path. */
function pathBounds(d: string): [number, number, number, number] | undefined {
  if (!/^\s*M[\d\s.,eL+-]+$/i.test(d)) return undefined;
  const numbers = (d.match(/-?\d*\.?\d+(?:e[+-]?\d+)?/gi) ?? []).map(Number);
  const xs = numbers.filter((_, index) => index % 2 === 0);
  const ys = numbers.filter((_, index) => index % 2 === 1);
  if (xs.length < 2 || ys.length < 2) return undefined;
  return [Math.min(...xs), Math.min(...ys), Math.max(...xs), Math.max(...ys)];
}

/**
 * Draws the box of each class of a drawn class diagram as a rectangle with the corners of the elements of the diagrams
 * of the parts (class `class-box`, before the paths it stands for): mermaid draws the box as paths with square corners,
 * whose look src/styles/class-diagrams.css then hides.
 */
export function roundClassBoxes(svg: Element): void {
  for (const outline of svg.querySelectorAll("g.node .outer-path")) {
    if (outline.querySelector(":scope > .class-box")) continue;
    const bounds = pathBounds(outline.querySelector("path")?.getAttribute("d") ?? "");
    if (!bounds) continue;
    const [left, top, right, bottom] = bounds;
    const box = svg.ownerDocument.createElementNS("http://www.w3.org/2000/svg", "rect");
    const attributes = {
      class: "class-box",
      x: left,
      y: top,
      width: right - left,
      height: bottom - top,
      rx: cornerRadius,
    };
    for (const [name, value] of Object.entries(attributes)) box.setAttribute(name, String(value));
    outline.prepend(box);
  }
}
