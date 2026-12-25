import { Handle, Position, type Node, type NodeProps } from "@xyflow/react";
import { flowHref } from "../../../item/item-href";
import type { Box, Line } from "../graph";
import { useSelection } from "../selection";
import { opensPhase, type DecisionShape } from "../size";
import type { Move } from "../moves";
import { model, stepText } from "../types";

export type BoxNode = Node<{ box: Box; shape: DecisionShape }, "box">;

function nameOf({ to, toStep }: Move): string {
  const { name, steps } = model.flows[to];
  return toStep === undefined ? name : stepText(steps[toStep]);
}

function MoveLinks({ line }: { line: Line }) {
  return line.moves.map((move) => (
    <a
      key={`${move.kind}-${move.to}-${move.toStep}`}
      className={`flows-chip flows-chip-${move.kind} ${move.toStep === undefined ? "" : "flows-chip-to-step"} nodrag nopan`}
      href={flowHref(move.to, move.toStep)}
      title={`流れ「${model.flows[move.to].name}」へ移る`}
    >
      <span className="flows-chip-kind">{move.kind === "detail" ? "詳しく" : "使う"}</span>
      <span className="flows-chip-name">{nameOf(move)}</span>
      <span aria-hidden>→</span>
    </a>
  ));
}

function LineRow({ line }: { line: Line }) {
  const { step, select } = useSelection();
  const classes = ["flows-line", "nodrag", "nopan"];
  if (step === line.step) classes.push("flows-line-selected");
  if (line.phase !== undefined) classes.push("flows-line-phase");
  return (
    <div className={classes.join(" ")} onClick={() => select(line.step)}>
      <button type="button" className="flows-line-main" aria-pressed={step === line.step}>
        <span className="flows-number">{line.number}</span>
        <span className="flows-line-text">{line.text}</span>
      </button>
      <MoveLinks line={line} />
    </div>
  );
}

const outlines: Record<DecisionShape, string> = {
  hexagon: "6,0.5 94,0.5 99.7,50 94,99.5 6,99.5 0.3,50",
  diamond: "50,0.5 99.7,50 50,99.5 0.3,50",
};

export function BoxNodeView({ data: { box, shape } }: NodeProps<BoxNode>) {
  const kind = box.kind === "decision" ? `flows-box-decision flows-box-${shape}` : `flows-box-${box.kind}`;
  return (
    <div className={`flows-box ${kind}`}>
      <Handle type="target" position={Position.Top} className="flows-handle" />
      {box.kind === "decision" && (
        <svg className="flows-outline" viewBox="0 0 100 100" preserveAspectRatio="none" aria-hidden>
          <polygon points={outlines[shape]} vectorEffect="non-scaling-stroke" />
        </svg>
      )}
      {box.kind === "unstated" && <span>流れに記述なし</span>}
      {box.isStart && <div className="flows-tag flows-tag-start">はじまり</div>}
      {box.lines.map((line, index) => (
        <div key={line.step}>
          {opensPhase(box, index) && <div className="flows-phase">時点: {line.phase}</div>}
          <LineRow line={line} />
        </div>
      ))}
      {box.isEnd && <div className="flows-tag flows-tag-end">ここで終わる</div>}
      <Handle type="source" position={Position.Bottom} className="flows-handle" />
    </div>
  );
}
