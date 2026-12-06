import { isLikeC4ViewId, ReactLikeC4 } from "likec4:react";
import { useEffect, useRef } from "react";
import { diagramHidden, diagramShown, type XYFlow } from "../transition/diagrams.ts";
import { useViewport } from "../viewport/viewport.ts";
import { nodeRenderers } from "./nodes.tsx";
import { keepReadable } from "./keep-readable.ts";

const fitPadding = 24;

interface DiagramProps {
  viewId: string;
  /** Called with the view an element opens (a module's diagram) when the element is clicked. */
  onOpen: (viewId: string) => void;
  /** Called with the ends (the elements) of a relation when its line is clicked. */
  onOpenRelation?: (source: string, target: string) => void;
}

/** The diagram of a view, fitted to the card, or from its top at the readable zoom when it does not fit at that zoom. */
export function Diagram({ viewId, onOpen, onOpenRelation }: DiagramProps) {
  const xyflow = useRef<XYFlow | null>(null);
  const canvas = useRef<HTMLDivElement>(null);
  const stopReadable = useRef<(() => void) | null>(null);
  // Below the wide range, a diagram centered across is cut on both sides, which hides its left, where its flow starts.
  const viewport = useViewport();
  const fromLeft = useRef(false);
  useEffect(() => {
    fromLeft.current = viewport !== "wide";
  }, [viewport]);
  useEffect(
    () => () => {
      stopReadable.current?.();
      stopReadable.current = null;
      if (xyflow.current) diagramHidden(viewId, xyflow.current);
    },
    [viewId],
  );
  if (!isLikeC4ViewId(viewId)) return null;
  return (
    <div className="diagram-canvas" ref={canvas}>
      {/* A new diagram for each view: changing the view of a diagram would play LikeC4's own zoom between the views,
          which the page's view transition replaces. */}
      <ReactLikeC4
        key={viewId}
        viewId={viewId}
        renderNodes={nodeRenderers}
        onInitialized={(instances) => {
          const flow = instances.xyflow;
          stopReadable.current?.();
          stopReadable.current = canvas.current
            ? keepReadable(instances.diagram, flow, canvas.current, fitPadding, () => fromLeft.current)
            : null;
          xyflow.current = flow;
          diagramShown(viewId, flow);
        }}
        onNodeClick={(node) => {
          if (node.navigateTo) onOpen(node.navigateTo);
        }}
        onEdgeClick={(edge) => onOpenRelation?.(edge.source, edge.target)}
        showNavigationButtons={false}
        controls={false}
        enableSearch={false}
        pannable
        zoomable
        reactFlowProps={{ panOnScroll: true, zoomOnScroll: false }}
        background="transparent"
        fitViewPadding={fitPadding}
      />
    </div>
  );
}
