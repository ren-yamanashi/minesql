import { isLikeC4ViewId, ReactLikeC4 } from "likec4:react";
import { useEffect, useRef } from "react";
import { diagramHidden, diagramShown, type XYFlow } from "../transition/diagrams.ts";
import { useDiagramAccess } from "../ui/diagram-readouts.ts";
import { TextAlternative } from "../ui/text-alternative.tsx";
import { useViewport } from "../viewport/viewport.ts";
import { ChosenElement, nodeRenderers } from "./nodes.tsx";
import { keepReadable } from "./keep-readable.ts";

export const fitPadding = 24;

export interface DiagramProps {
  viewId: string;
  /** What the diagram is called (`Diagram of <module>`). */
  name: string;
  /** Called with the view an element opens (a module's diagram) when the element is clicked. */
  onOpen: (viewId: string) => void;
  /** Called with the ends (the elements) of a relation when its line is clicked. */
  onOpenRelation?: (source: string, target: string) => void;
  /** The ends of the relations whose lines open a page. */
  relations?: readonly (readonly [string, string])[];
  /** The elements the reader chooses by clicking them, in place of opening what they open, and the one chosen. */
  choice?: { elements: string[]; chosen: string; onChoose: (element: string) => void };
}

/** The diagram of a view, fitted to the card, or from its top at the readable zoom when it does not fit at that zoom. */
export function Diagram({ viewId, name, onOpen, onOpenRelation, relations = [], choice }: DiagramProps) {
  const xyflow = useRef<XYFlow | null>(null);
  const canvas = useRef<HTMLDivElement>(null);
  const stopReadable = useRef<(() => void) | null>(null);
  const access = useDiagramAccess(viewId, name, relations);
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
    <ChosenElement value={choice?.chosen}>
      <TextAlternative groups={access.text} />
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
            access.attach(canvas.current, (dx, dy) => {
              const { x, y, zoom } = flow.getViewport();
              void flow.setViewport({ x: x + dx, y: y + dy, zoom });
            });
            xyflow.current = flow;
            diagramShown(viewId, flow);
          }}
          onNodeClick={(node) => {
            if (choice?.elements.includes(node.id)) choice.onChoose(node.id);
            else if (node.navigateTo) onOpen(node.navigateTo);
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
    </ChosenElement>
  );
}
