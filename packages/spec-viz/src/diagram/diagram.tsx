import { isLikeC4ViewId, ReactLikeC4 } from "likec4:react";
import { useEffect, useRef } from "react";
import { diagramHidden, diagramShown, type XYFlow } from "../transition/diagrams.ts";
import { nodeRenderers } from "./nodes.tsx";
import { Tooltip } from "./tooltip.tsx";

interface DiagramProps {
  viewId: string;
  /** Called with the view an element opens (a module's diagram) when the element is clicked. */
  onOpen: (viewId: string) => void;
}

/** The diagram of a view, fitted to the card. */
export function Diagram({ viewId, onOpen }: DiagramProps) {
  const xyflow = useRef<XYFlow | null>(null);
  useEffect(
    () => () => {
      if (xyflow.current) diagramHidden(viewId, xyflow.current);
    },
    [viewId],
  );
  if (!isLikeC4ViewId(viewId)) return null;
  return (
    <div className="diagram-canvas">
      {/* A new diagram for each view: changing the view of a diagram would play LikeC4's own zoom between the views,
          which the page's view transition replaces. */}
      <ReactLikeC4
        key={viewId}
        viewId={viewId}
        renderNodes={nodeRenderers}
        onInitialized={(instances) => {
          xyflow.current = instances.xyflow;
          diagramShown(viewId, instances.xyflow);
        }}
        onNodeClick={(node) => {
          if (node.navigateTo) onOpen(node.navigateTo);
        }}
        showNavigationButtons={false}
        controls={false}
        enableSearch={false}
        pannable
        zoomable
        reactFlowProps={{ panOnScroll: true, zoomOnScroll: false }}
        background="transparent"
        fitViewPadding={24}
      />
      <Tooltip />
    </div>
  );
}
