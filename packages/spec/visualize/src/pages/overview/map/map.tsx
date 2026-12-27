import { type CSSProperties, memo, type MouseEvent, useCallback } from "react";
import { parseHash, useRoute } from "../../../route/route";
import { NODE_HEIGHT } from "../../operate/layout";
import type { TreeNode } from "../../operate/tree";
import { NodeLevel } from "../node-level";
import { nodeHref, placeOf } from "../place";
import { kindOf, sampleTree as tree } from "../sample";
import { TreeLevel } from "../tree-level";
import { Minimap } from "./minimap";
import { boxOf, INSIDE, INSIDE_SCALE, insideOf, world } from "./scene";
import { useMap } from "./use-map";
import { fit, meets, type Size, visible } from "./view";
import "./map.css";

/** Room beside the inside of a node for the buttons and the small tree, in pixels. */
const SIDE = 250;
/** The heights of a node on the screen at which its inside starts to show and is shown in full. */
const FADE = { from: 300, to: 380 };
const BUTTON_STEP = 1.6;

const limitsOf = (port: Size): [number, number] => [
  fit(world, port).scale * 0.8,
  fit(insideOf(tree.nodes[0]), port, SIDE).scale * 3,
];

const Inside = memo(function Inside({ node }: { node: TreeNode }) {
  return (
    <div className="overview-inside" style={{ ...INSIDE, transform: `scale(${INSIDE_SCALE})` }}>
      <h2>
        {kindOf(tree, node)} (ページ {node.page})
      </h2>
      <NodeLevel node={node} />
    </div>
  );
});

/** The tree as a map: coming closer to a node shows what is inside it. */
export function TreeMap({ node }: { node?: TreeNode }) {
  const route = useRoute();
  const targetOf = useCallback(
    (port: Size) => (node === undefined ? fit(world, port) : fit(insideOf(node), port, SIDE)),
    [node],
  );
  const { ref, port, view, zoom, flyBack, handlers } = useMap({ world, targetOf, limitsOf });
  const seen = port && view && visible(view, port);
  const height = (view?.scale ?? 0) * NODE_HEIGHT;
  const detail = Math.min(1, Math.max(0, (height - FADE.from) / (FADE.to - FADE.from)));
  const isWhole = port !== undefined && view !== undefined && view.scale <= fit(world, port).scale * 1.2;

  // The address stays when the reader moves the map by hand, so a link to the same place changes nothing in it
  const onClick = ({ target }: MouseEvent) => {
    const link = (target as Element).closest("a")?.getAttribute("href");
    if (!link) return;
    const place = placeOf(parseHash(link));
    if (parseHash(link).page === route.page && place.node === node && place.steps.length === 0) flyBack();
  };

  return (
    <div className="overview-map" onClick={onClick}>
      <div ref={ref} className="overview-map-window" {...handlers}>
        {port && view && seen && (
          <div
            className="overview-map-world"
            style={
              {
                "--map-scale": view.scale,
                width: world.width,
                height: world.height,
                transform: `translate(${port.width / 2 - view.x * view.scale}px, ${port.height / 2 - view.y * view.scale}px) scale(${view.scale})`,
              } as CSSProperties
            }
          >
            <TreeLevel isNamed={detail === 0} />
            {detail > 0 &&
              tree.nodes
                .filter((one) => meets(boxOf(one), seen))
                .map((one) => {
                  const box = boxOf(one);
                  return (
                    <div
                      key={one.id}
                      className={`overview-map-node${detail === 1 ? " is-open" : ""}`}
                      style={{ left: box.x, top: box.y, width: box.width, height: box.height, opacity: detail }}
                    >
                      <div style={{ position: "absolute", left: insideOf(one).x - box.x }}>
                        <Inside node={one} />
                      </div>
                    </div>
                  );
                })}
          </div>
        )}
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
        {!isWhole && seen && <Minimap seen={seen} />}
      </div>
    </div>
  );
}
