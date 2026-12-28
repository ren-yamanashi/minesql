import { type Grab, isSizable } from "./arrange";
import type { Placed, PlacedBox, PlacedLine } from "./layout";

/** What a press on the part of the picture grabs. */
export const grabs = (grab: Grab) => ({ "data-grab": JSON.stringify(grab) });

const CORNER = 10;

function Corners({ placed: { box, x, y, width, height } }: { placed: PlacedBox }) {
  return [true, false].map((isFirst) => (
    <rect
      key={String(isFirst)}
      className="grip-corner"
      x={isFirst ? x - CORNER / 2 : x + width - CORNER / 2}
      y={isFirst ? y - CORNER / 2 : y + height - CORNER / 2}
      width={CORNER}
      height={CORNER}
      {...grabs({ kind: "corner", id: box.id, isFirst })}
    />
  ));
}

function LineGrips({ placed: { line, points, label } }: { placed: PlacedLine }) {
  const { id } = line;
  const parts = points.slice(1).map((to, at) => ({ from: points[at], to }));
  return (
    <g>
      {parts.map(({ from, to }, at) => (
        <path
          key={at}
          className={`grip-part ${Math.abs(from.x - to.x) < 0.5 ? "is-upright" : ""}`}
          d={`M ${from.x} ${from.y} L ${to.x} ${to.y}`}
          {...grabs({ kind: "part", id, at })}
        />
      ))}
      {[points[0], points[points.length - 1]].map(({ x, y }, at) => (
        <circle key={at} className="grip-end" cx={x} cy={y} r="4" {...grabs({ kind: "end", id, isFirst: at === 0 })} />
      ))}
      {label !== undefined && (
        <rect
          className="grip-label"
          x={label.x}
          y={label.y}
          width={label.width}
          height={label.height}
          {...grabs({ kind: "label", id })}
        />
      )}
    </g>
  );
}

/** What the reader drags to arrange the diagram, over the boxes, which are dragged themselves. */
export function Grips({ boxes, lines }: Placed) {
  return (
    <g className="grips">
      {lines.map((placed) => (
        <LineGrips key={placed.line.id} placed={placed} />
      ))}
      {boxes.filter(isSizable).map((placed) => (
        <Corners key={placed.box.id} placed={placed} />
      ))}
    </g>
  );
}
