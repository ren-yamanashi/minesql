import type { ReactNode } from "react";
import { BlockView } from "../buffer-operate/block-view";
import type { Block } from "../buffer-operate/pool";
import { ARROW, Arrowhead } from "../buffer-overview/arrowhead";
import "../buffer-operate/pool-view.css";
import "./shapes.css";

type PictureProps = { width: number; height: number; label: string; children: ReactNode };

/** The picture of a case, which gets narrower with its card. */
export function Picture({ width, height, label, children }: PictureProps) {
  return (
    <svg className="buffer-qa" viewBox={`0 0 ${width} ${height}`} width={width} role="img" aria-label={label}>
      <Arrowhead />
      {children}
    </svg>
  );
}

/** What a box stands for: something in memory, on disk, a thread, a block with changes, or something left out. */
export type Kind = "plain" | "memory" | "disk" | "thread" | "dirty" | "off";

type BoxProps = {
  x: number;
  y: number;
  width: number;
  height: number;
  lines?: string[];
  kind?: Kind;
  /** Whether the box is what the picture is about. */
  isMarked?: boolean;
};

const LINE = 16;

/** A box with its lines of text in its middle. */
export function Box({ x, y, width, height, lines = [], kind = "plain", isMarked = false }: BoxProps) {
  const first = y + height / 2 + 4 - ((lines.length - 1) * LINE) / 2;
  return (
    <g className={`buffer-qa-box is-${kind}${isMarked ? " is-marked" : ""}`}>
      <rect x={x} y={y} width={width} height={height} rx="5" />
      {lines.map((line, at) => (
        <text key={line} x={x + width / 2} y={first + at * LINE}>
          {line}
        </text>
      ))}
    </g>
  );
}

type Anchor = "start" | "middle" | "end";

type LabelProps = { x: number; y: number; text: string; anchor?: Anchor; isMuted?: boolean; isStrong?: boolean };

export function Label({ x, y, text, anchor = "middle", isMuted = false, isStrong = false }: LabelProps) {
  const classes = ["buffer-qa-label", `is-${anchor}`, isMuted && "is-muted", isStrong && "is-strong"];
  return (
    <text className={classes.filter(Boolean).join(" ")} x={x} y={y}>
      {text}
    </text>
  );
}

type FlowProps = { d: string; text?: string; x?: number; y?: number; anchor?: Anchor; isStruck?: boolean };

/** A line with an arrowhead at its end and what it says beside it. One that is struck stands for what does not happen. */
export function Flow({ d, text, x, y, anchor = "middle", isStruck = false }: FlowProps) {
  return (
    <g className={`buffer-qa-flow${isStruck ? " is-struck" : ""}`}>
      <path d={d} markerEnd={ARROW} />
      {text !== undefined && <Label x={x ?? 0} y={y ?? 0} text={text} anchor={anchor} />}
    </g>
  );
}

/** A line without an arrowhead: a bracket over a span, or a link between two things. */
export function Stroke({ d, isMarked = false }: { d: string; isMarked?: boolean }) {
  return <path className={`buffer-qa-stroke${isMarked ? " is-marked" : ""}`} d={d} />;
}

/** A bracket that opens downward over the span from `from` to `to`, or upward when it is below the span. */
export function Bracket({ from, to, y, isBelow = false }: { from: number; to: number; y: number; isBelow?: boolean }) {
  const end = isBelow ? -6 : 6;
  return <Stroke d={`M${from} ${y + end} v${-end} H${to} v${end}`} isMarked />;
}

const block = (id: number, page: number, change: Partial<Block>): Block => ({
  id,
  page,
  pins: 0,
  io: "none",
  evictionsAtHead: 0,
  ...change,
});

/** A block with a dirty page as the simulation draws it, with what another thread holds of it. */
export function DirtyBlock({
  id,
  page,
  x,
  y,
  held = {},
}: {
  id: number;
  page: number;
  x: number;
  y: number;
  held?: Partial<Block>;
}) {
  return (
    <g className="pool pool-picture">
      <BlockView
        block={block(id, page, { oldestLsn: 100, newestLsn: 100, ...held })}
        place={{ x, y }}
        isReady={false}
        isFocused={false}
        isScanned={false}
      />
    </g>
  );
}
