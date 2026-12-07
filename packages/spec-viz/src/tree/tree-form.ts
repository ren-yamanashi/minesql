import { type RefObject, useLayoutEffect, useRef, useState } from "react";

/**
 * How a tree is laid out: `spread`, the children of a node side by side under it, or `indented`, each child below the
 * one before it and indented under its parent.
 */
export type TreeForm = "spread" | "indented";

/**
 * The form of a tree that is `needed` px wide when spread (undefined until measured) in a space `available` px wide:
 * spread when it fits, so that a tree too wide for the space is not cut or scrolled.
 */
export function treeForm(needed: number | undefined, available: number): TreeForm {
  return needed === undefined || needed <= available ? "spread" : "indented";
}

/**
 * The form of the tree drawn in `list`, in the space of `canvas`: measured as spread before the screen shows it, and
 * again each time the space changes its width or the tree is drawn anew (`drawn`).
 */
export function useTreeForm(drawn: unknown): {
  canvas: RefObject<HTMLDivElement | null>;
  list: RefObject<HTMLUListElement | null>;
  form: TreeForm;
} {
  const canvas = useRef<HTMLDivElement>(null);
  const list = useRef<HTMLUListElement>(null);
  const [needed, setNeeded] = useState<number>();
  const [available, setAvailable] = useState(Number.POSITIVE_INFINITY);
  const form = treeForm(needed, available);
  useLayoutEffect(() => {
    const element = canvas.current;
    if (!element) return undefined;
    setAvailable(element.clientWidth);
    const observer = new ResizeObserver(() => setAvailable(element.clientWidth));
    observer.observe(element);
    return () => observer.disconnect();
  }, []);
  useLayoutEffect(() => {
    // The width of the spread tree is known only while it is drawn spread: an indented one keeps the last measured.
    if (form === "spread" && list.current) setNeeded(list.current.offsetWidth);
  }, [form, drawn, available]);
  return { canvas, list, form };
}
