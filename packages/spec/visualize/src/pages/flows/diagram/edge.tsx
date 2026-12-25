import { BaseEdge, EdgeLabelRenderer, type Edge, type EdgeProps } from "@xyflow/react";
import type { Area, Point } from "../layout";

export type RoutedEdge = Edge<
  { points: Point[]; label?: Area; text?: string; href?: string; look: "solid" | "dashed" | "rule" },
  "routed"
>;

const RADIUS = 8;

const towards = (from: Point, to: Point, distance: number): Point => {
  const length = Math.hypot(to.x - from.x, to.y - from.y);
  const ratio = length === 0 ? 0 : Math.min(distance, length / 2) / length;
  return { x: from.x + (to.x - from.x) * ratio, y: from.y + (to.y - from.y) * ratio };
};

/** The path through the points, with the corners rounded. */
export function pathOf(points: Point[]): string {
  const [start, ...rest] = points;
  const parts = rest.map((point, index) => {
    const next = rest[index + 1];
    if (next === undefined) return `L ${point.x} ${point.y}`;
    const before = towards(point, points[index], RADIUS);
    const after = towards(point, next, RADIUS);
    return `L ${before.x} ${before.y} Q ${point.x} ${point.y} ${after.x} ${after.y}`;
  });
  return `M ${start.x} ${start.y} ${parts.join(" ")}`;
}

function Label({ area, text, href, look }: { area: Area; text: string; href?: string; look: string }) {
  const style = { transform: `translate(${area.x}px, ${area.y}px)`, width: area.width, height: area.height };
  const className = `flows-edge-label flows-edge-label-${look} nodrag nopan`;
  if (href === undefined) {
    return (
      <span className={className} style={style}>
        {text}
      </span>
    );
  }
  return (
    <a className={className} style={style} href={href}>
      {text}
    </a>
  );
}

export function RoutedEdgeView({ id, data, markerEnd }: EdgeProps<RoutedEdge>) {
  if (data === undefined || data.points.length === 0) return null;
  const { points, label, text, href, look } = data;
  return (
    <>
      <BaseEdge id={id} path={pathOf(points)} markerEnd={markerEnd} className={`flows-edge-${look}`} />
      {label !== undefined && text !== undefined && (
        <EdgeLabelRenderer>
          <Label area={label} text={text} href={href} look={look} />
        </EdgeLabelRenderer>
      )}
    </>
  );
}
