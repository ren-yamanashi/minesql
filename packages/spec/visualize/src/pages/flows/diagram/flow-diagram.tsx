import { useEffect, useState } from "react";
import { itemHref } from "../../../item/item-href";
import { graphOf, type Arrow, type FlowGraph } from "../graph";
import { inListedOrder, place, type LayoutArrow, type Placed } from "../layout";
import { sizeOf, type DecisionShape } from "../size";
import { model } from "../types";
import { arrowHead, Canvas } from "./canvas";
import type { RoutedEdge } from "./edge";
import { BoxNodeView, type BoxNode } from "./node";

const nodeTypes = { box: BoxNodeView };

const labels: Record<Arrow["kind"], { text: string; width: number } | undefined> = {
  next: undefined,
  yes: { text: "はい", width: 40 },
  no: { text: "いいえ", width: 52 },
  rule: { text: "規則に当たれば", width: 112 },
};

const corners = { next: "bottom", yes: "bottom", no: "right", rule: "left" } as const;

function layoutArrow({ id, from, to, kind }: Arrow): LayoutArrow {
  const label = labels[kind];
  return {
    id,
    from,
    to,
    label: label === undefined ? undefined : { width: label.width, height: 22 },
    corner: corners[kind],
  };
}

export function layoutOf(graph: FlowGraph, shape: DecisionShape): Promise<Placed> {
  const nodes = graph.boxes.map((box) => ({
    id: box.id,
    ...sizeOf(box, shape),
    corners: box.kind === "decision" && shape === "diamond",
  }));
  return place(nodes, graph.arrows.map(layoutArrow), "DOWN", inListedOrder);
}

const nodesOf = (graph: FlowGraph, placed: Placed, shape: DecisionShape): BoxNode[] =>
  graph.boxes.map((box) => {
    const { x, y, width, height } = placed.nodes[box.id];
    // React Flow turns pointer events off on nodes that can be neither dragged nor selected
    const style = { pointerEvents: "all" as const };
    return { id: box.id, type: "box", position: { x, y }, width, height, data: { box, shape }, style };
  });

const edgesOf = (graph: FlowGraph, placed: Placed): RoutedEdge[] =>
  graph.arrows.map(({ id, from, to, kind, rule }) => ({
    id,
    type: "routed",
    source: from,
    target: to,
    markerEnd: arrowHead(kind === "rule" ? "#b25a00" : "#5c6878"),
    data: {
      ...placed.arrows[id],
      text: labels[kind]?.text,
      look: kind === "rule" ? "rule" : "solid",
      href: rule === undefined ? undefined : itemHref(`rules.${rule}`),
    },
  }));

type Laid = { key: string; graph: FlowGraph; placed: Placed };

type Props = { flowId: string; step?: string; grouped: boolean; shape: DecisionShape };

export function FlowDiagram({ flowId, step, grouped, shape }: Props) {
  const key = [flowId, grouped, shape].join("/");
  const [laid, setLaid] = useState<Laid>();
  const [error, setError] = useState<Error>();

  useEffect(() => {
    let current = true;
    const graph = graphOf(model, flowId, grouped);
    layoutOf(graph, shape).then(
      (placed) => current && setLaid({ key, graph, placed }),
      (reason: Error) => current && setError(reason),
    );
    return () => {
      current = false;
    };
  }, [key, flowId, grouped, shape]);

  // A promise's rejection does not reach the error boundary unless it is thrown while rendering
  if (error !== undefined) throw error;
  if (laid === undefined || laid.key !== key) return <div className="flows-canvas" />;
  const { graph, placed } = laid;
  const opened = graph.boxes.find((box) =>
    step === undefined ? box.isStart : box.lines.some((line) => line.step === step),
  );
  return (
    <Canvas
      key={key}
      nodes={nodesOf(graph, placed, shape)}
      edges={edgesOf(graph, placed)}
      nodeTypes={nodeTypes}
      placed={placed}
      direction="DOWN"
      first={opened && placed.nodes[opened.id]}
    />
  );
}
