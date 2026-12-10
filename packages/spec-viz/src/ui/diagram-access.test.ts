import { JSDOM } from "jsdom";
import { afterEach, describe, expect, it, vi } from "vite-plus/test";
import { type DiagramAccess, makeDiagramAccessible } from "./diagram-access.ts";

afterEach(() => {
  vi.unstubAllGlobals();
});

/** Where an element is drawn on the screen. */
interface Box {
  left: number;
  top: number;
  width: number;
  height: number;
}

/**
 * A diagram as LikeC4 draws it in the shadow root of an element of the canvas: the pane, the line `a->b` before the
 * elements `a` and `b`, and the link of LikeC4's credit. The browser's document is the page's.
 */
function drawnDiagram() {
  const { window } = new JSDOM('<div id="canvas"><div id="host"></div></div>');
  vi.stubGlobal("document", window.document);
  vi.stubGlobal("MutationObserver", window.MutationObserver);
  vi.stubGlobal("requestAnimationFrame", (callback: FrameRequestCallback) => {
    callback(0);
    return 0;
  });
  const canvas = window.document.querySelector<HTMLElement>("#canvas");
  const root = window.document.querySelector("#host")?.attachShadow({ mode: "open" });
  if (!canvas || !root) throw new Error("no canvas");
  root.innerHTML = [
    '<div class="react-flow" tabindex="0">',
    '<svg><g class="react-flow__edge" data-id="a->b" tabindex="0" aria-label="edge"></g></svg>',
    '<div class="react-flow__node" data-id="a" tabindex="0" aria-label="node a" aria-describedby="d"></div>',
    '<div class="react-flow__node" data-id="b" tabindex="0" aria-label="node b"></div>',
    "</div>",
    '<div class="react-flow__attribution"><a href="#credit">LikeC4</a></div>',
  ].join("");
  const element = (selector: string) => {
    const found = root.querySelector<HTMLElement>(selector);
    if (!found) throw new Error(`no ${selector}`);
    return found;
  };
  const place = (selector: string, box: Box) => {
    const rect = { ...box, right: box.left + box.width, bottom: box.top + box.height, x: box.left, y: box.top };
    element(selector).getBoundingClientRect = () => rect as DOMRect;
  };
  const pressTab = (shiftKey = false) => {
    const event = new window.KeyboardEvent("keydown", { key: "Tab", shiftKey, cancelable: true });
    canvas.dispatchEvent(event);
    return event.defaultPrevented;
  };
  return { window, canvas, root, element, place, pressTab };
}

/** The readouts of the diagram: the element `a` and the line, which does not take the keyboard's stop. */
function readouts(pans: [number, number][] = []): DiagramAccess {
  return {
    name: "コネクションハンドラーの図",
    roles: { element: "要素", line: "線" },
    elements: new Map([["a", { label: "受付", focusable: true }]]),
    lines: new Map([["a->b", { label: "受付から渡す", focusable: false }]]),
    pan: (dx, dy) => pans.push([dx, dy]),
  };
}

const named = (element: Element) =>
  ["aria-label", "aria-roledescription", "aria-describedby", "tabindex"].map((name) => element.getAttribute(name));
const settled = () => new Promise((resolve) => setTimeout(resolve, 0));

describe("makeDiagramAccessible", () => {
  it("leaves a canvas without a drawn diagram as it is", () => {
    // GIVEN
    const { document } = new JSDOM('<div id="canvas"><div class="react-flow__node" data-id="a"></div></div>').window;
    const canvas = document.querySelector<HTMLElement>("#canvas");
    if (!canvas) throw new Error("no canvas");
    const before = canvas.innerHTML;

    // WHEN
    const stop = makeDiagramAccessible(canvas, readouts());

    // THEN
    expect(stop()).toBeUndefined();
    expect(canvas.innerHTML).toBe(before);
  });

  it("names the diagram, and the elements and the lines that have readouts, leaving the others' stops out of the keyboard's", () => {
    // GIVEN
    const { canvas, root, element } = drawnDiagram();

    // WHEN
    makeDiagramAccessible(canvas, readouts());
    makeDiagramAccessible(canvas, readouts());

    // THEN
    expect([element(".react-flow").getAttribute("aria-label"), element(".react-flow").getAttribute("role")]).toEqual([
      "コネクションハンドラーの図",
      "group",
    ]);
    expect(named(element('[data-id="a"]'))).toEqual(["受付", "要素", null, "0"]);
    expect(named(element('[data-id="a->b"]'))).toEqual(["受付から渡す", "線", null, "-1"]);
    expect(named(element('[data-id="b"]'))).toEqual(["node b", null, null, "0"]);
    expect(root.querySelectorAll("style[data-diagram-access]")).toHaveLength(1);
  });

  it("names the elements LikeC4 draws again, until the function returned stops it", async () => {
    // GIVEN
    const { canvas, element } = drawnDiagram();
    const stop = makeDiagramAccessible(canvas, readouts());

    // WHEN
    element('[data-id="a"]').setAttribute("aria-label", "node a");
    element(".react-flow").append(element('[data-id="a"]').cloneNode());
    await settled();
    const renamed = element('[data-id="a"]').getAttribute("aria-label");
    stop();
    element('[data-id="a"]').setAttribute("aria-label", "node a");
    element(".react-flow").append(element('[data-id="a"]').cloneNode());
    await settled();

    // THEN
    expect([renamed, element('[data-id="a"]').getAttribute("aria-label")]).toEqual(["受付", "node a"]);
  });

  it("moves the keyboard among the stops in the order they are drawn on the screen, then to the credit, and back to the pane", () => {
    // GIVEN
    const { canvas, root, element, place, pressTab } = drawnDiagram();
    makeDiagramAccessible(canvas, { ...readouts(), lines: new Map() });
    place('[data-id="a->b"]', { left: 50, top: 100, width: 20, height: 20 });
    place('[data-id="a"]', { left: 200, top: 4, width: 20, height: 20 });
    place('[data-id="b"]', { left: 10, top: 0, width: 20, height: 20 });
    element('[data-id="b"]').focus();

    // WHEN
    const forward = [1, 2, 3].map(() => [
      pressTab(),
      root.activeElement?.getAttribute("data-id") ?? root.activeElement?.tagName,
    ]);
    element('[data-id="b"]').focus();
    const backward = [pressTab(true), root.activeElement?.className];

    // THEN
    expect(forward).toEqual([
      [true, "a"],
      [true, "a->b"],
      [true, "A"],
    ]);
    expect(backward).toEqual([true, "react-flow"]);
  });

  it("pans the drawing to bring the focused element wholly into view, inside the diagram's edge", () => {
    // GIVEN
    const pans: [number, number][] = [];
    const { canvas, element, place } = drawnDiagram();
    makeDiagramAccessible(canvas, readouts(pans));
    place(".react-flow", { left: 0, top: 0, width: 400, height: 300 });
    place('[data-id="a"]', { left: 390, top: 100, width: 50, height: 50 });
    place('[data-id="b"]', { left: 100, top: 100, width: 50, height: 50 });

    // WHEN
    element('[data-id="a"]').focus();
    element('[data-id="b"]').focus();

    // THEN
    expect(pans).toEqual([[-56, 0]]);
  });
});
