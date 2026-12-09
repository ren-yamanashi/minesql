/**
 * Makes an element of a drawing made by another library (a box of a mermaid flowchart) a link: a click on it, or Enter
 * with the focus on it, calls `open`, and screen readers read it by its label. Making it a link again replaces `open`.
 */
export function linkDrawn(element: Element & GlobalEventHandlers, label: string, open: () => void): void {
  element.setAttribute("tabindex", "0");
  element.setAttribute("role", "link");
  element.setAttribute("aria-label", label);
  element.onclick = () => open();
  element.onkeydown = (event) => {
    if (event.key === "Enter") open();
  };
}
