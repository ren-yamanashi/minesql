import { parseHash, useRoute } from "../../../route/route";
import { nodeHref, placeOf } from "../place";
import { TreeLevel } from "../tree-level";
import { Minimap } from "./minimap";
import { Sheet, titleOf } from "./panel";
import { PanelMap } from "./panel-map";
import { type Panel, panelAt, panels } from "./panels";
import { size } from "./scene";

const addressOf = (hash: string): string => {
  const route = parseHash(hash);
  const { node, steps } = placeOf(route);
  return nodeHref(route, node?.id, steps);
};

function panelOf(address: string): Panel | undefined {
  const { node, steps } = placeOf(parseHash(address));
  return node && panelAt(node, steps);
}

/** The tree as a map: coming closer to a node, and then to a box in it, shows what is inside. */
export function TreeMap() {
  const route = useRoute();
  const { node, steps } = placeOf(route);
  return (
    <PanelMap
      panels={panels}
      size={size}
      address={nodeHref(route, node?.id, steps)}
      addressOf={(link) => (parseHash(link).page === route.page ? addressOf(link) : undefined)}
      panelOf={panelOf}
      whole={{ title: "ツリー全体", href: nodeHref(route) }}
      trailOf={(here) =>
        Array.from({ length: here.steps.length + 1 }, (_, count) => ({
          title: titleOf(here.node, here.steps.slice(0, count)),
          href: nodeHref(route, here.node.id, here.steps.slice(0, count)),
        }))
      }
      wholeOf={(isNamed) => <TreeLevel isNamed={isNamed} />}
      sheetOf={({ node, steps }) => <Sheet node={node} steps={steps} />}
      minimapOf={(seen) => <Minimap seen={seen} />}
    />
  );
}
