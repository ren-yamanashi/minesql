import { createPortal } from "react-dom";
import { useHovered } from "./hover.ts";

/** The description of the element under the mouse, above it (below it near the top of the window). */
export function Tooltip() {
  const hovered = useHovered();
  if (!hovered) return null;
  const { rect } = hovered;
  const below = rect.top < 160;
  const style = {
    left: Math.min(Math.max(rect.left + rect.width / 2, 180), innerWidth - 180),
    top: below ? rect.bottom + 10 : rect.top - 10,
  };
  return createPortal(
    <div className={`tooltip ${below ? "tooltip-below" : ""}`} style={style} role="tooltip">
      <div className="tooltip-title">{hovered.title}</div>
      {/* The HTML is built from the specification's Markdown at build time by LikeC4, or escaped by fieldHtml. */}
      <div className="tooltip-body" dangerouslySetInnerHTML={{ __html: hovered.html }} />
    </div>,
    document.body,
  );
}
