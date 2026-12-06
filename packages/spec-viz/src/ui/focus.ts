/**
 * Moves the focus to content the page has just brought into view (an opened table), so that the keyboard goes on from
 * there. Content that does not take the focus of its own is made to take it from a script only.
 */
export function moveFocusTo(element: HTMLElement): void {
  if (element.tabIndex < 0 && !element.hasAttribute("tabindex")) element.setAttribute("tabindex", "-1");
  element.focus({ preventScroll: true });
}
