import { useRoute } from "../../route/route";
import { layoutModel } from "./layout-model";
import type { MapNode } from "./map";
import { MiniBand } from "./mini-band";
import { useWidth } from "./use-width";
import { fieldCount, layoutHref, nameOf } from "./view";

const INDENT = 36;

const elementName = (id: string): string => layoutModel.elements[layoutModel.layouts[id].of]?.name ?? "";

function edgeText(node: MapNode): string | undefined {
  if (node.edge === undefined || node.parent === undefined) return undefined;
  if ("label" in node.edge) return `${elementName(node.parent)}は${elementName(node.id)}を${node.edge.label}`;
  const target = `${nameOf(node.parent)} の「${node.edge.field}」`;
  return node.edge.via === undefined ? `${target}の中` : `${target}の規則の、1 つの場合`;
}

/** The same nesting as the map, one layout per line and indented under the one it is inside of. */
export function EntryList({ nodes }: { nodes: MapNode[] }) {
  const route = useRoute();
  const [ref, total] = useWidth(1000);
  return (
    <div ref={ref} className="layouts-list">
      {nodes.map((node) => (
        <a
          key={node.id}
          className="layouts-list-item"
          href={layoutHref(route, node.id)}
          style={{ marginLeft: node.depth * INDENT }}
        >
          <span className="layouts-map-title">
            {nameOf(node.id)} <small>{fieldCount(node.id)}</small>
            {edgeText(node) && <em>↳ {edgeText(node)}</em>}
          </span>
          <MiniBand id={node.id} width={total - node.depth * INDENT} height={58} />
        </a>
      ))}
    </div>
  );
}
