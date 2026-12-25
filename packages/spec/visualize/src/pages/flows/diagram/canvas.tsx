import { Controls, MarkerType, MiniMap, ReactFlow, type Edge, type Node, type NodeTypes } from "@xyflow/react";
import { useRef, useState, type ComponentProps } from "react";
import "@xyflow/react/dist/style.css";
import type { Area, Direction, Placed } from "../layout";
import { RoutedEdgeView } from "./edge";

type Props = {
  nodes: Node[];
  edges: Edge[];
  nodeTypes: NodeTypes;
  placed: Placed;
  direction: Direction;
  /** The box to show first when the whole diagram does not fit in a readable size. */
  first?: Area;
};

const edgeTypes = { routed: RoutedEdgeView };
const MARGIN = 20;
const READABLE_ZOOM = 0.8;
const MINIMAP = { width: 130, height: 200 };

type Viewport = { x: number; y: number; zoom: number };
type Size = { width: number; height: number };

/** The whole diagram when it stays readable, or else its start (or `first`) at a readable size. */
export function openingViewport(pane: Size, { size }: Placed, direction: Direction, first?: Area): Viewport {
  const fits = (length: number, total: number): number => (length - MARGIN * 2) / total;
  const whole = Math.min(1, fits(pane.width, size.width), fits(pane.height, size.height));
  const center = (length: number, total: number, zoom: number): number => (length - total * zoom) / 2;
  if (whole >= READABLE_ZOOM) {
    return { x: center(pane.width, size.width, whole), y: center(pane.height, size.height, whole), zoom: whole };
  }
  const down = direction === "DOWN";
  const across = down ? fits(pane.width, size.width) : fits(pane.height, size.height);
  const zoom = Math.min(1, Math.max(READABLE_ZOOM, across));
  const along = (length: number, total: number, at: number, span: number): number => {
    const wanted = length / 2 - (at + span / 2) * zoom;
    return Math.min(MARGIN, Math.max(length - MARGIN - total * zoom, wanted));
  };
  const place = (length: number, total: number, at = 0, span = 0): number =>
    total * zoom <= length - MARGIN * 2 ? center(length, total, zoom) : along(length, total, at, span);
  return {
    x: place(pane.width, size.width, first?.x, first?.width),
    y: place(pane.height, size.height, first?.y, first?.height),
    zoom,
  };
}

export const arrowHead = (color: string): Edge["markerEnd"] => ({
  type: MarkerType.ArrowClosed,
  width: 18,
  height: 18,
  color,
});

export function Canvas({ nodes, edges, nodeTypes, placed, direction, first }: Props) {
  const pane = useRef<HTMLDivElement>(null);
  const [overflows, setOverflows] = useState(false);
  const onInit: ComponentProps<typeof ReactFlow>["onInit"] = (instance) => {
    if (pane.current === null) return;
    const { width, height } = pane.current.getBoundingClientRect();
    const overflowsAt = ({ zoom }: Viewport): boolean =>
      placed.size.height * zoom > height || placed.size.width * zoom > width;
    const viewport = openingViewport({ width, height }, placed, direction, first);
    setOverflows(overflowsAt(viewport));
    if (!overflowsAt(viewport) || direction === "RIGHT") {
      void instance.setViewport(viewport);
      return;
    }
    const beside = openingViewport({ width: width - MINIMAP.width - MARGIN, height }, placed, direction, first);
    // A diagram too wide to stand beside the map may still fit in the pane, partly under the map
    const x = placed.size.width * beside.zoom + MARGIN * 2 <= width ? Math.max(MARGIN, beside.x) : beside.x;
    void instance.setViewport({ ...beside, x });
  };
  return (
    <div className="flows-canvas" ref={pane}>
      <ReactFlow
        nodes={nodes}
        edges={edges}
        nodeTypes={nodeTypes}
        edgeTypes={edgeTypes}
        onInit={onInit}
        minZoom={0.2}
        maxZoom={2}
        panOnScroll
        zoomOnDoubleClick={false}
        nodesDraggable={false}
        nodesConnectable={false}
        nodesFocusable={false}
        edgesFocusable={false}
        elementsSelectable={false}
      >
        <Controls showInteractive={false} position="bottom-right" />
        {overflows && (
          <MiniMap
            pannable
            zoomable
            position="top-right"
            style={MINIMAP}
            nodeColor="#aeb9c8"
            maskColor="rgba(28, 36, 48, 0.12)"
            ariaLabel="図の全体の中の、今見えている範囲"
          />
        )}
      </ReactFlow>
    </div>
  );
}
