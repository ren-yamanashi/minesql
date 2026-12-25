import { useRoute } from "../../route/route";
import { bandOf } from "./band";
import { layoutModel } from "./layout-model";
import type { MapNode } from "./map";
import { hasVerticalNames, MiniBand, miniSpans } from "./mini-band";
import { useWidth } from "./use-width";
import { fieldCount, layoutHref, nameOf } from "./view";

const TITLE = 30;
const BETWEEN = 70;
const GAP = 14;

type Box = { node: MapNode; left: number; width: number; top: number; band: number };

/** The place of every layout. A row is as tall as its names need, which is more when a name is written vertically. */
function boxesOf(nodes: MapNode[], total: number): { boxes: Box[]; height: number } {
  const boxes: Box[] = [];
  let top = 0;
  const levels = Math.max(...nodes.map((node) => node.depth)) + 1;
  for (let depth = 0; depth < levels; depth++) {
    const row = nodes.filter((node) => node.depth === depth);
    const width = (node: MapNode) => node.width * total - GAP;
    const band = row.some((node) => hasVerticalNames(node.id, width(node))) ? 136 : 76;
    for (const node of row) boxes.push({ node, left: node.left * total + GAP / 2, width: width(node), top, band });
    top += TITLE + band + BETWEEN;
  }
  return { boxes, height: top - BETWEEN };
}

const bottomOf = (box: Box): number => box.top + TITLE + box.band;
const middleOf = (box: Box): number => box.left + box.width / 2;

/** From a field of the upper band to the whole lower band, as a magnifier does. */
function Zoom({ box, parent, field, via }: { box: Box; parent: Box; field: string; via?: string }) {
  const cells = bandOf(layoutModel.layouts[parent.node.id]).cells;
  const span = miniSpans(parent.node.id, parent.width)[cells.findIndex((cell) => cell.name === field)];
  const from = parent.left + span.left;
  const points = [
    [from, bottomOf(parent)],
    [from + span.width, bottomOf(parent)],
    [box.left + box.width, box.top],
    [box.left, box.top],
  ];
  const middle = (from + span.width / 2 + middleOf(box)) / 2;
  return (
    <g>
      <polygon className="layouts-zoom" points={points.map((point) => point.join(",")).join(" ")} />
      {via !== undefined && (
        <text className="layouts-zoom-label" x={middle} y={(bottomOf(parent) + box.top) / 2 + 4}>
          規則の 1 つの場合
        </text>
      )}
    </g>
  );
}

/** One line from the upper band that branches to every layout of the element it has. */
function Hold({ boxes, parent }: { boxes: Box[]; parent: Box }) {
  const bus = boxes[0].top - 18;
  const centers = boxes.map(middleOf);
  const last = centers[centers.length - 1];
  const drops = centers.map((center) => `M ${center} ${bus} V ${boxes[0].top}`).join(" ");
  const path = `M ${(centers[0] + last) / 2} ${bottomOf(parent)} V ${bus} M ${centers[0]} ${bus} H ${last} ${drops}`;
  return <path className="layouts-hold" d={path} />;
}

function HoldLabel({ boxes, parent }: { boxes: Box[]; parent: Box }) {
  const element = (box: Box) => layoutModel.elements[layoutModel.layouts[box.node.id].of]?.name;
  const edge = boxes[0].node.edge;
  const left = (middleOf(boxes[0]) + middleOf(boxes[boxes.length - 1])) / 2;
  return (
    <span className="layouts-map-label" style={{ left, top: bottomOf(parent) + 14 }}>
      {element(parent)}は{element(boxes[0])}を{edge !== undefined && "label" in edge && edge.label}
    </span>
  );
}

export function EntryMap({ nodes }: { nodes: MapNode[] }) {
  const route = useRoute();
  const [ref, total] = useWidth(1280);
  const { boxes, height } = boxesOf(nodes, total);
  const byId = new Map(boxes.map((box) => [box.node.id, box]));
  const holds = boxes
    .map((parent) => ({
      parent,
      children: boxes.filter(({ node }) => node.parent === parent.node.id && node.edge && "label" in node.edge),
    }))
    .filter(({ children }) => children.length > 0);
  return (
    <div ref={ref} className="layouts-map-frame">
      <div className="layouts-map" style={{ width: total, height }}>
        <svg width={total} height={height} aria-hidden="true">
          {boxes.map((box) => {
            const { parent, edge, id } = box.node;
            const upper = byId.get(parent ?? "");
            if (upper === undefined || edge === undefined || !("field" in edge)) return null;
            return <Zoom key={id} box={box} parent={upper} field={edge.field} via={edge.via} />;
          })}
          {holds.map(({ parent, children }) => (
            <Hold key={parent.node.id} boxes={children} parent={parent} />
          ))}
        </svg>
        {boxes.map(({ node, left, width, top, band }) => (
          <a
            key={node.id}
            className="layouts-map-node"
            href={layoutHref(route, node.id)}
            style={{ left, top, width }}
            title={`${nameOf(node.id)} (${fieldCount(node.id)}) を開く`}
          >
            <span className="layouts-map-title">{nameOf(node.id)}</span>
            <MiniBand id={node.id} width={width} height={band} />
          </a>
        ))}
        {holds.map(({ parent, children }) => (
          <HoldLabel key={parent.node.id} boxes={children} parent={parent} />
        ))}
      </div>
    </div>
  );
}
