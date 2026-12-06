import { createPortal } from "react-dom";
import { useViewport } from "../viewport/viewport.ts";
import { useHovered } from "./hover.ts";

/**
 * The description of the element under the mouse, above it (below it near the top of the window); on a narrow
 * screen, across the bottom of the screen, where the finger that touched the element does not hide it.
 */
export function Tooltip() {
  const hovered = useHovered();
  const docked = useViewport() === "narrow";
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
    <div className={`tooltip ${placement}`} style={style} role="tooltip">
      <div className="tooltip-title">{hovered.title}</div>
      {/* The HTML is built from the specification's Markdown at build time by LikeC4, or escaped by fieldHtml. */}
      <div className="tooltip-body" dangerouslySetInnerHTML={{ __html: hovered.html }} />
    </div>,
    document.body,
  );
}
