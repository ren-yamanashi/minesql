import { useEffect, useRef } from "react";
import { createPortal } from "react-dom";
import { useViewport } from "../viewport/viewport.ts";
import { hideHovered, keepHovered, releaseHovered, useHovered } from "./hint-store.ts";

/**
 * The description of the element under the mouse or with the focus, above it (below it near the top of the window); on
 * a narrow screen, across the bottom of the screen, where the finger that touched the element does not hide it. It stays
 * while the mouse is on it (see leaveHovered), and Escape hides it.
 */
export function Tooltip() {
  const hovered = useHovered();
  const docked = useViewport() === "narrow";
  const box = useRef<HTMLDivElement>(null);
  const id = hovered?.id;
  useEffect(() => {
    if (id === undefined) return undefined;
    const onKey = (event: KeyboardEvent) => {
      if (event.key === "Escape") hideHovered();
    };
    const element = box.current;
    const leave = () => releaseHovered(id);
    addEventListener("keydown", onKey);
    element?.addEventListener("mouseenter", keepHovered);
    element?.addEventListener("mouseleave", leave);
    return () => {
      removeEventListener("keydown", onKey);
      element?.removeEventListener("mouseenter", keepHovered);
      element?.removeEventListener("mouseleave", leave);
    };
  }, [id]);
  if (!hovered) return null;
  const { rect } = hovered;
  const below = rect.top < 160;
  const style = docked
    ? undefined
    : {
        left: Math.min(Math.max(rect.left + rect.width / 2, 180), innerWidth - 180),
        top: below ? rect.bottom + 10 : rect.top - 10,
      };
  const placement = docked ? "tooltip-docked" : below ? "tooltip-below" : "";
  return createPortal(
    <div className={`tooltip ${placement}`} style={style} role="tooltip" ref={box}>
      <div className="tooltip-title">{hovered.title}</div>
      {/* The HTML is built from the specification's Markdown at build time by LikeC4, or escaped by fieldHtml. */}
      <div className="tooltip-body" dangerouslySetInnerHTML={{ __html: hovered.html }} />
    </div>,
    document.body,
  );
}
