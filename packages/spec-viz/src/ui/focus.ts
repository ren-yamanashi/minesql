import { useEffect, useRef } from "react";
import { reveal } from "./reveal.ts";

/**
 * Moves the focus to content the page has just brought into view (an opened table), so that the keyboard goes on from
 * there. Content that does not take the focus of its own is made to take it from a script only.
 */
export function moveFocusTo(element: HTMLElement): void {
  if (element.tabIndex < 0 && !element.hasAttribute("tabindex")) element.setAttribute("tabindex", "-1");
  element.focus({ preventScroll: true });
}

/**
 * The focus of a walk the reader moves by choosing (a state diagram): after `chose`, once `step` changes, the focus
 * moves to the first button of `choices`, or at the end to `restart`, and the page scrolls to show it with `current`.
 */
export function useFocusAfterChoice(step: unknown, ended: boolean) {
  const chosen = useRef(false);
  const choices = useRef<HTMLDivElement>(null);
  const current = useRef<HTMLDivElement>(null);
  const restart = useRef<HTMLButtonElement>(null);
  useEffect(() => {
    if (!chosen.current) return;
    chosen.current = false;
    const next = ended ? restart.current : choices.current?.querySelector<HTMLElement>("button");
    if (next) moveFocusTo(next);
    // The restart button is in the bar that stays in sight: only the drawing is scrolled to.
    const shown = ended ? [current.current] : [next, current.current];
    reveal(shown.filter((element): element is HTMLElement => element instanceof HTMLElement));
  }, [step, ended]);
  const chose = () => {
    chosen.current = true;
  };
  return { chose, choices, current, restart };
}
