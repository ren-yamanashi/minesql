import { isLikeC4ViewId, ReactLikeC4 } from "likec4:react";
import type { ReactLikeC4Props } from "likec4/react";
import { useRef } from "react";
import { nodeRenderers } from "./nodes.tsx";
import { Tooltip } from "./tooltip.tsx";

type Initialized = Parameters<NonNullable<ReactLikeC4Props["onInitialized"]>>[0];

interface DiagramProps {
  viewId: string;
  /** Called with the view an element opens (a module's diagram) when the element is clicked. */
  onOpen: (viewId: string) => void;
}

/** One diagram for every page: LikeC4 zooms into the next view when the page changes, and back out on going back. */
export function Diagram({ viewId, onOpen }: DiagramProps) {
  const initialized = useRef<Initialized | null>(null);
  if (!isLikeC4ViewId(viewId)) return null;
  return (
    <div className="diagram-canvas">
      <ReactLikeC4
        viewId={viewId}
        renderNodes={nodeRenderers}
        onInitialized={(instances) => {
          initialized.current = instances;
        }}
        onNodeClick={(node) => {
          // Through LikeC4's navigation, which records the current viewport in its history: going back returns to
          // where the reader was. Without the clicked node, LikeC4 zooms into the next view from its center; from the
          // node, it would first place the next view's element on the clicked node and leave most of the card empty.
          if (node.navigateTo) initialized.current?.diagram.navigateTo(node.navigateTo);
        }}
        onNavigateTo={onOpen}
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
