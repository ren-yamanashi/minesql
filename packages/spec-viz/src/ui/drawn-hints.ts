import { enterHovered, hideHovered, leaveHovered, showHovered } from "./hint-store.ts";
import type { Hint } from "./hint.ts";

/** An element of a drawing made by another library (an SVG of mermaid), with what it shows on hover and focus. */
export interface DrawnHint {
  element: Element;
  hint: Hint;
  /** What a screen reader reads for the element. */
  label: string;
  /** What a screen reader calls the kind of the element. */
  role: string;
}

/** The attributes that make a drawn element a stop of the keyboard that screen readers read by its label. */
export function drawnAttributes(label: string, role: string): Record<string, string> {
  return { tabindex: "0", role: "img", "aria-roledescription": role, "aria-label": label };
}

/**
 * Makes each element show its hint under the mouse and while it has the focus, the keyboard stop at it, and screen
 * readers read it by its label. Returns the function that undoes it.
 */
export function showHintsOnDrawn(drawn: DrawnHint[]): () => void {
  const undo = drawn.map(({ element, hint, label, role }) => {
    const shown = () => ({ ...hint, rect: element.getBoundingClientRect() });
    const enter = () => enterHovered(shown());
    const leave = () => leaveHovered(hint.id);
    const focus = () => showHovered(shown());
    const blur = () => hideHovered(hint.id);
    for (const [name, value] of Object.entries(drawnAttributes(label, role))) element.setAttribute(name, value);
    element.addEventListener("mouseenter", enter);
    element.addEventListener("mouseleave", leave);
    element.addEventListener("focus", focus);
    element.addEventListener("blur", blur);
    return () => {
      element.removeEventListener("mouseenter", enter);
      element.removeEventListener("mouseleave", leave);
      element.removeEventListener("focus", focus);
      element.removeEventListener("blur", blur);
      hideHovered(hint.id);
    };
  });
  return () => undo.forEach((done) => done());
}
