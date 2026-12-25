import { Handle, Position, type Node, type NodeProps } from "@xyflow/react";
import { useEffect, useState } from "react";
import { arrowHead, Canvas } from "../diagram/canvas";
import type { RoutedEdge } from "../diagram/edge";
import { place, type Placed } from "../layout";
import { flowLinks, movesOf } from "../moves";
import { model } from "../types";
import { FlowCard } from "./flow-card";

type CardNode = Node<{ flow: string }, "card">;

const CARD = { width: 250, height: 82 };
const links = flowLinks(movesOf(model)).map((link) => ({ ...link, id: `${link.from}-${link.kind}-${link.to}` }));
const ids = Object.keys(model.flows);

function CardNodeView({ data }: NodeProps<CardNode>) {
  return (
    <>
      <Handle type="target" position={Position.Left} className="flows-handle" />
      <FlowCard flow={data.flow} withFocus />
      <Handle type="source" position={Position.Right} className="flows-handle" />
    </>
  );
}

const nodeTypes = { card: CardNodeView };

const nodesOf = (placed: Placed): CardNode[] =>
  ids.map((id) => {
    const { x, y } = placed.nodes[id];
    return { id, type: "card", position: { x, y }, ...CARD, data: { flow: id }, style: { pointerEvents: "all" } };
  });

const edgesOf = (placed: Placed): RoutedEdge[] =>
  links.map(({ id, from, to, kind }) => ({
    id,
    type: "routed",
    source: from,
    target: to,
    markerEnd: arrowHead("#5c6878"),
    data: { ...placed.arrows[id], look: kind === "detail" ? "solid" : "dashed" },
  }));

export function FlowMap() {
  const [placed, setPlaced] = useState<Placed>();
  useEffect(() => {
    void place(
      ids.map((id) => ({ id, ...CARD })),
      links,
      "RIGHT",
    ).then(setPlaced);
  }, []);
  if (placed === undefined) return <div className="flows-canvas" />;
  return (
    <Canvas nodes={nodesOf(placed)} edges={edgesOf(placed)} nodeTypes={nodeTypes} placed={placed} direction="RIGHT" />
  );
}
