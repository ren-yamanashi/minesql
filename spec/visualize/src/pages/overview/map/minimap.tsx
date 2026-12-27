import { useRoute } from "../../../route/route";
import { nodeHref } from "../place";
import { kindOf, sampleTree as tree } from "../sample";
import { boxOf, world } from "./scene";
import type { Box } from "../../../map/view";

const boxes = new Map(tree.nodes.map((node) => [node.id, boxOf(node)]));

const lines = tree.nodes.flatMap(({ id, records }) =>
  records.flatMap(({ child }) => {
    const [from, to] = [boxes.get(id), boxes.get(child ?? "")];
    if (from === undefined || to === undefined) return [];
    return [`M ${from.x + from.width / 2} ${from.y + from.height} L ${to.x + to.width / 2} ${to.y}`];
  }),
);

/** The whole tree in small, with a frame around what the reader is looking at. */
export function Minimap({ seen }: { seen: Box }) {
  const route = useRoute();
  return (
    <svg
      className="overview-minimap"
      viewBox={`${world.x} ${world.y} ${world.width} ${world.height}`}
      aria-label="ツリー全体と、今見ている場所"
    >
      <path d={lines.join(" ")} />
      {tree.nodes.map((node) => {
        const { x, y, width, height } = boxOf(node);
        const name = `${kindOf(tree, node)} ページ ${node.page}`;
        return (
          <a key={node.id} href={nodeHref(route, node.id)} aria-label={`${name} へ移る`}>
            <title>{name}</title>
            <rect className="overview-minimap-area" x={x - 16} y={y - 34} width={width + 32} height={height + 68} />
            <rect className="overview-minimap-node" x={x} y={y} width={width} height={height} rx="8" />
          </a>
        );
      })}
      <rect className="overview-minimap-seen" x={seen.x} y={seen.y} width={seen.width} height={seen.height} />
    </svg>
  );
}
