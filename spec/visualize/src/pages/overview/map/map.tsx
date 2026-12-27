import { type CSSProperties, type MouseEvent, useCallback } from "react";
import { parseHash, useRoute } from "../../../route/route";
import { nodeHref, placeOf } from "../place";
import { TreeLevel } from "../tree-level";
import { Minimap } from "./minimap";
import { PanelView, titleOf } from "./panel";
import { fitPanel, isTreeShown, isWithin, limitsOf, panelAt, panelInMiddle, shownPanels } from "./panels";
import { size, world } from "./scene";
import { useMap } from "../../../map/use-map";
import { fit, type Size, visible } from "../../../map/view";
import "./map.css";

const BUTTON_STEP = 1.6;

const addressOf = (hash: string): string => {
  const route = parseHash(hash);
  const { node, steps } = placeOf(route);
  return nodeHref(route, node?.id, steps);
};

/** The tree as a map: coming closer to a node, and then to a box in it, shows what is inside. */
export function TreeMap() {
  const route = useRoute();
  const { node, steps } = placeOf(route);
  const address = nodeHref(route, node?.id, steps);
  const targetOf = useCallback(
    (port: Size) => {
      const place = placeOf(parseHash(address));
      const panel = place.node && panelAt(place.node, place.steps);
      return panel === undefined ? fit(world, port) : fitPanel(panel, port);
    },
    [address],
  );
  const { ref, port, view, zoom, flyBack, handlers } = useMap({ world, targetOf, limitsOf });
  const shown = port && view ? shownPanels(view, port) : [];
  const here = view && panelInMiddle(shown, view);
  const isWhole = port !== undefined && view !== undefined && view.scale <= fit(world, port).scale * 1.2;
  const trail = [
    { title: "ツリー全体", href: nodeHref(route) },
    ...(here === undefined
      ? []
      : Array.from({ length: here.steps.length + 1 }, (_, count) => ({
          title: titleOf(here.node, here.steps.slice(0, count)),
          href: nodeHref(route, here.node.id, here.steps.slice(0, count)),
        }))),
  ];

  // The address stays when the reader moves the map by hand, so a link to the same place changes nothing in it
  const onClick = ({ target }: MouseEvent) => {
    const link = (target as Element).closest("a")?.getAttribute("href");
    if (link && parseHash(link).page === route.page && addressOf(link) === address) flyBack();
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
          {port && view && isTreeShown(view) && (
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
              <TreeLevel isNamed={shown.length === 0} />
            </div>
          )}
          {port &&
            view &&
            shown.map((panel) => (
              <PanelView
                key={nodeHref(route, panel.node.id, panel.steps)}
                panel={panel}
                isHere={panel === here}
                isAbove={here !== undefined && isWithin(panel, here)}
                view={view}
                port={port}
              />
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
            {!isWhole && <a href={nodeHref(route)}>全体に戻る</a>}
          </div>
          {!isWhole && port && view && <Minimap seen={visible(view, port)} />}
        </div>
      </div>
    </div>
  );
}
