import { type RefObject, useEffect } from "react";
import { enterHovered, hideHovered, leaveHovered, showHovered } from "./hint-store.ts";

/** What the tooltip says about an element. */
export interface Hint {
  id: string;
  title: string;
  /** The description as HTML. */
  html: string;
}

/**
 * The props that show the hint of an element under the mouse and while it has the focus, and the function that hides
 * it. An element that takes the focus of its own (a button) passes `focusable: false`; any other is made to take it.
 * The hint stays a moment after the mouse leaves, so that the mouse can move onto it.
 */
export function hintTrigger(hint: Hint, focusable = true) {
  const shown = (element: Element) => ({ ...hint, rect: element.getBoundingClientRect() });
  const hide = () => hideHovered(hint.id);
  return {
    props: {
      ...(focusable ? { tabIndex: 0 } : {}),
      onMouseEnter: (event: { currentTarget: Element }) => enterHovered(shown(event.currentTarget)),
      onMouseLeave: () => leaveHovered(hint.id),
      onFocus: (event: { currentTarget: Element }) => showHovered(shown(event.currentTarget)),
      onBlur: hide,
    },
    hide,
  };
}

/**
 * Shows the hint of an element of a diagram while LikeC4 marks it as hovered (`hovered`), and while its node (the
 * element LikeC4 gives the focus) has the focus. No hint (undefined) shows nothing.
 */
export function useNodeHint(ref: RefObject<HTMLElement | null>, hint: Hint | undefined, hovered: boolean): void {
  const { id, title, html } = hint ?? { id: "", title: "", html: "" };
  useEffect(() => {
    const element = ref.current;
    if (!hovered || !element || !id) return undefined;
    enterHovered({ id, title, html, rect: element.getBoundingClientRect() });
    return () => leaveHovered(id);
  }, [id, title, html, hovered, ref]);
  // A node that goes (the page changes) takes its hint with it at once.
  useEffect(() => () => hideHovered(id), [id]);
  useEffect(() => {
    const element = ref.current;
    const node = element?.closest<HTMLElement>(".react-flow__node");
    if (!element || !node || !id) return undefined;
    // Measured after the diagram has brought the focused node into view (see makeDiagramAccessible).
    const show = () =>
      requestAnimationFrame(() =>
        requestAnimationFrame(() => {
          if (node.matches(":focus")) showHovered({ id, title, html, rect: element.getBoundingClientRect() });
        }),
      );
    const hide = () => hideHovered(id);
    node.addEventListener("focus", show);
    node.addEventListener("blur", hide);
    return () => {
      node.removeEventListener("focus", show);
      node.removeEventListener("blur", hide);
    };
  }, [id, title, html, ref]);
}
