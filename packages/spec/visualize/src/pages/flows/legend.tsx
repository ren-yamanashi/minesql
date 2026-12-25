import type { ReactNode } from "react";
import type { FlowGraph } from "./graph";
import type { DecisionShape } from "./size";

function Entry({ sign, children }: { sign: ReactNode; children: ReactNode }) {
  return (
    <span className="flows-legend-entry">
      {sign}
      {children}
    </span>
  );
}

function LineSign({ look }: { look: "solid" | "dashed" | "rule" }) {
  return (
    <svg width="34" height="12" aria-hidden className={`flows-legend-line flows-edge-${look}`}>
      <path d="M1 6H27" />
      <polygon points="26,2 33,6 26,10" />
    </svg>
  );
}

const shapes: Record<DecisionShape, string> = {
  hexagon: "5,1 25,1 29,8 25,15 5,15 1,8",
  diamond: "15,1 29,8 15,15 1,8",
};

type FlowLegendProps = { shape: DecisionShape; grouped: boolean; graph: FlowGraph };

/** Explains only the signs that the graph has. */
export function FlowLegend({ shape, grouped, graph: { boxes, arrows } }: FlowLegendProps) {
  const moves = boxes.flatMap((box) => box.lines.flatMap((line) => line.moves));
  const hasRule = arrows.some((arrow) => arrow.kind === "rule");
  const hasUnstated = boxes.some((box) => box.kind === "unstated");
  const hasDecision = boxes.some((box) => box.kind === "decision");
  return (
    <div className="flows-legend" aria-label="凡例">
      <Entry sign={<span className="flows-legend-box" />}>
        {grouped ? "動作 (1 つの箱の中は番号の順に行う)" : "動作"}
      </Entry>
      {hasDecision && (
        <Entry
          sign={
            <svg width="30" height="16" className="flows-legend-decision" aria-hidden>
              <polygon points={shapes[shape]} />
            </svg>
          }
        >
          分岐
        </Entry>
      )}
      {arrows.length > 0 && <Entry sign={<LineSign look="solid" />}>次に行う段</Entry>}
      {hasRule && <Entry sign={<LineSign look="rule" />}>規則に当たるときだけ進む先</Entry>}
      {hasUnstated && (
        <Entry sign={<span className="flows-legend-box flows-legend-unstated" />}>先が流れに書かれていない</Entry>
      )}
      {moves.some((move) => move.kind === "detail") && (
        <Entry sign={<span className="flows-chip-kind flows-legend-detail">詳しく</span>}>
          その段を細かく書いた流れへ移る
        </Entry>
      )}
      {moves.some((move) => move.kind === "uses") && (
        <Entry sign={<span className="flows-chip-kind flows-legend-uses">使う</span>}>その段が行う別の流れへ移る</Entry>
      )}
    </div>
  );
}

export function MapLegend() {
  return (
    <div className="flows-legend" aria-label="凡例">
      <Entry sign={<LineSign look="solid" />}>矢印の先が、元の流れの段を詳しく書いている</Entry>
      <Entry sign={<LineSign look="dashed" />}>元の流れの段が、矢印の先の流れを使う</Entry>
    </div>
  );
}
