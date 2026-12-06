import style from "./diagram-access.css?inline";
import type { Readout } from "./diagram-text.ts";
import { screenOrder } from "./screen-order.ts";

/** What the screen reader reads for a diagram drawn by LikeC4, and where the keyboard stops in it. */
export interface DiagramAccess {
  /** The name of the diagram. */
  name: string;
  /** The words for an element and a line, read before each one's label. */
  roles: { element: string; line: string };
  /** By the id of the element or of the line. */
  elements: Map<string, Readout>;
  lines: Map<string, Readout>;
  /** Moves the drawing by the pixels on the screen (right and down are positive). */
  pan: (dx: number, dy: number) => void;
}

const drawnSelector = ".react-flow__node[tabindex], .react-flow__edge[tabindex]";
const otherSelector = "a[href]";

/**
 * Names the elements and the lines LikeC4 draws in `canvas` in the site's language, leaves out of the keyboard's
 * stops those that neither open a page nor show a description, and moves the keyboard among the rest in the order
 * they are drawn on the screen (LikeC4 puts every line before every element). Returns the function that stops it.
 */
export function makeDiagramAccessible(canvas: HTMLElement, access: DiagramAccess): () => void {
  const root = [...canvas.querySelectorAll("*")].find((element) => element.shadowRoot)?.shadowRoot;
  if (!root) return () => undefined;
  if (!root.querySelector("style[data-diagram-access]")) {
    const sheet = document.createElement("style");
    sheet.dataset["diagramAccess"] = "";
    sheet.textContent = style;
    root.append(sheet);
  }
  const apply = () => {
    const pane = root.querySelector(".react-flow");
    pane?.setAttribute("aria-label", access.name);
    pane?.setAttribute("role", "group");
    name(root.querySelectorAll(".react-flow__node[data-id]"), access.elements, access.roles.element);
    name(root.querySelectorAll(".react-flow__edge[data-id]"), access.lines, access.roles.line);
  };
  apply();
  const observer = new MutationObserver(apply);
  observer.observe(root, { childList: true, subtree: true });
  const onKey = (event: KeyboardEvent) => moveInScreenOrder(event, root);
  canvas.addEventListener("keydown", onKey, true);
  const onFocus = () => requestAnimationFrame(() => reveal(root, access.pan));
  root.addEventListener("focusin", onFocus);
  return () => {
    observer.disconnect();
    canvas.removeEventListener("keydown", onKey, true);
    root.removeEventListener("focusin", onFocus);
  };
}

// LikeC4 describes every element and line in English; the readout says what pressing Enter does instead.
function name(drawn: NodeListOf<Element>, readouts: Map<string, Readout>, role: string) {
  for (const element of drawn) {
    const readout = readouts.get(element.getAttribute("data-id") ?? "");
    if (!readout) continue;
    if (element.getAttribute("aria-label") !== readout.label) element.setAttribute("aria-label", readout.label);
    element.setAttribute("aria-roledescription", role);
    element.removeAttribute("aria-describedby");
    if (!readout.focusable) element.setAttribute("tabindex", "-1");
  }
}

/** How far inside the diagram's edge a focused element is brought. */
const revealMargin = 16;

// LikeC4 brings a focused element into view only when it is wholly out of it, and misplaces an element drawn inside
// another one; the focused element is brought wholly into view here instead.
function reveal(root: ShadowRoot, pan: (dx: number, dy: number) => void) {
  const active = root.activeElement;
  const pane = root.querySelector(".react-flow");
  if (!active?.matches(drawnSelector) || !pane) return;
  const shown = pane.getBoundingClientRect();
  const drawn = active.getBoundingClientRect();
  const shift = (start: number, end: number, from: number, to: number) => {
    if (end - start > to - from - revealMargin * 2) return from + revealMargin - start;
    if (start < from + revealMargin) return from + revealMargin - start;
    if (end > to - revealMargin) return to - revealMargin - end;
    return 0;
  };
  const dx = shift(drawn.left, drawn.right, shown.left, shown.right);
  const dy = shift(drawn.top, drawn.bottom, shown.top, shown.bottom);
  if (dx !== 0 || dy !== 0) pan(dx, dy);
}

function moveInScreenOrder(event: KeyboardEvent, root: ShadowRoot) {
  if (event.key !== "Tab" || event.altKey || event.ctrlKey || event.metaKey) return;
  const active = root.activeElement;
  const pane = root.querySelector<HTMLElement>(".react-flow");
  if (!active || !pane) return;
  const focusable = (selector: string) =>
    [...root.querySelectorAll<HTMLElement | SVGElement>(selector)].filter((element) => element.tabIndex >= 0);
  // The elements and the lines move together when the diagram pans; the links around them (LikeC4's credit) stay.
  const drawn = focusable(drawnSelector);
  const others = focusable(otherSelector);
  const ordered = [
    ...screenOrder(drawn.map((stop) => stop.getBoundingClientRect())).flatMap((index) => drawn[index] ?? []),
    ...others,
  ];
  const stops = [...drawn, ...others];
  const at = ordered.indexOf(active as HTMLElement | SVGElement);
  if (active !== pane && at < 0) return;
  const next = event.shiftKey ? (at < 0 ? undefined : (ordered[at - 1] ?? pane)) : ordered[at + 1];
  if (next) {
    event.preventDefault();
    next.focus();
    return;
  }
  // Past the last stop on the screen: from the last stop in the document, the browser moves on out of the diagram.
  if (!event.shiftKey) stops.at(-1)?.focus();
}
