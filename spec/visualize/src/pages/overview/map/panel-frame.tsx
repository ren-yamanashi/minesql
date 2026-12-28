import type { ReactNode } from "react";
import { PANEL, shareOf } from "./nest";
import type { Box, Size, View } from "../../../map/view";

/** The shares of its largest size at which what is around the panel starts to fade and is the faintest. */
const VEIL = { from: 0.7, to: 0.95 };

type Props = {
  panel: { cover: Box; inside: Box; detail: number };
  /** Whether the reader is in this panel. */
  isHere: boolean;
  /** Whether it stands over the panels beside it, as the one the reader is in and those in it do. */
  isAbove: boolean;
  view: View;
  port: Size;
  children: ReactNode;
};

/** Placed in pixels of the window, since a browser has no transform exact enough for a box in a box in a box. */
export function PanelFrame({ panel, isHere, isAbove, view, port, children }: Props) {
  const { cover, inside, detail } = panel;
  const { scale } = view;
  const share = shareOf(panel, view, port);
  const veil = isHere ? Math.min(1, Math.max(0, (share - VEIL.from) / (VEIL.to - VEIL.from))) : 0;
  return (
    <div
      className={`overview-panel${detail === 1 ? " is-open" : ""}`}
      style={{
        zIndex: isAbove ? 1 : 0,
        boxShadow: `0 0 0 100vmax color-mix(in srgb, var(--surface) ${veil * 92}%, transparent)`,
        left: (cover.x - view.x) * scale + port.width / 2,
        top: (cover.y - view.y) * scale + port.height / 2,
        width: cover.width * scale,
        height: cover.height * scale,
        opacity: detail,
      }}
    >
      <div
        className="overview-sheet"
        style={{
          ...PANEL,
          left: (inside.x - cover.x) * scale,
          top: (inside.y - cover.y) * scale,
          transform: `scale(${(inside.width * scale) / PANEL.width})`,
        }}
      >
        {children}
      </div>
    </div>
  );
}
