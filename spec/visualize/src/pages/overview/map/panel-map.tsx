import { type CSSProperties, type MouseEvent, type ReactNode, useCallback } from "react";
import { fitPanel, isWholeShown, type Nest, type Panel } from "./nest";
import { PanelFrame } from "./panel-frame";
import { useMap } from "../../../map/use-map";
import { type Box, fit, type Size, visible } from "../../../map/view";
import "./map.css";

const BUTTON_STEP = 1.6;

export type Crumb = { title: string; href: string };

type Props<At> = {
  panels: Nest<At>;
  /** The size at which the whole picture is drawn. */
  size: Size;
  /** The address of the place the page is at. */
  address: string;
  /** The address of the place a link leads to, or nothing when it leads to another page. */
  addressOf: (link: string) => string | undefined;
  /** The panel that an address names, or nothing for the whole picture. It must stay the same function. */
  panelOf: (address: string) => Panel<At> | undefined;
  whole: Crumb;
  /** The panels on the way to the one the reader is in, from the outermost. */
  trailOf: (here: Panel<At>) => Crumb[];
  /** The whole picture, whose names would be in the way when the reader is close to a panel. */
  wholeOf: (isNamed: boolean) => ReactNode;
  sheetOf: (panel: Panel<At>) => ReactNode;
  /** The whole picture in small, with what the reader sees of it. */
  minimapOf?: (seen: Box) => ReactNode;
};

/** A picture as a map: coming closer to a box of it, and then to a box in that one, shows what is inside. */
export function PanelMap<At>(props: Props<At>) {
  const { panels, size, address, addressOf, panelOf, whole, trailOf, wholeOf, sheetOf, minimapOf } = props;
  const { world, limitsOf } = panels;
  const targetOf = useCallback(
    (port: Size) => {
      const panel = panelOf(address);
      return panel === undefined ? fit(world, port) : fitPanel(panel, port);
    },
    [address, panelOf, world],
  );
  const { ref, port, view, zoom, flyBack, handlers } = useMap({ world, targetOf, limitsOf });
  const shown = port && view ? panels.shownPanels(view, port) : [];
  const here = view && panels.panelInMiddle(shown, view);
  const isWhole = port !== undefined && view !== undefined && view.scale <= fit(world, port).scale * 1.2;
  const trail = [whole, ...(here === undefined ? [] : trailOf(here))];

  // The address stays when the reader moves the map by hand, so a link to the same place changes nothing in it
  const onClick = ({ target }: MouseEvent) => {
    const link = (target as Element).closest("a")?.getAttribute("href");
    if (link && addressOf(link) === address) flyBack();
  };

  return (
    <div onClick={onClick}>
      <nav className="overview-trail" aria-label="見ている場所">
        {trail.map(({ title, href }, at) => (
          <a key={href} href={href} aria-current={at === trail.length - 1 ? "page" : undefined}>
            {title}
          </a>
        ))}
      </nav>
      <div className="overview-map">
        <div ref={ref} className="overview-map-window" {...handlers}>
          {port && view && isWholeShown(view) && (
            <div
              className="overview-map-world"
              style={
                {
                  "--map-scale": view.scale,
                  width: size.width,
                  height: size.height,
                  transform: `translate(${port.width / 2 - view.x * view.scale}px, ${port.height / 2 - view.y * view.scale}px) scale(${view.scale})`,
                } as CSSProperties
              }
            >
              {wholeOf(shown.length === 0)}
            </div>
          )}
          {port &&
            view &&
            shown.map((panel) => (
              <PanelFrame
                key={panels.keyOf(panel)}
                panel={panel}
                isHere={panel === here}
                isAbove={here !== undefined && panels.isWithin(panel, here)}
                view={view}
                port={port}
              >
                {sheetOf(panel)}
              </PanelFrame>
            ))}
        </div>
        <div className="overview-map-side">
          <div className="overview-map-buttons">
            <button type="button" aria-label="拡大" onClick={() => zoom(BUTTON_STEP)}>
              ＋
            </button>
            <button type="button" aria-label="縮小" onClick={() => zoom(1 / BUTTON_STEP)}>
              −
            </button>
            {!isWhole && <a href={whole.href}>全体に戻る</a>}
          </div>
          {!isWhole && port && view && minimapOf?.(visible(view, port))}
        </div>
      </div>
    </div>
  );
}
