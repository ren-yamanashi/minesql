import type { ReactLikeC4Props } from "likec4/react";
import type { XYFlow } from "../transition/diagrams.ts";
import { diagramBounds, readableViewport } from "./readable.ts";

type DiagramApi = Parameters<NonNullable<ReactLikeC4Props["onInitialized"]>>[0]["diagram"];

/**
 * Shows the diagram at the readable zoom (see readableViewport) now, and again each time LikeC4 fits it to the pane
 * anew: after the pane changes its size or is double-clicked. `fromLeft` tells, each time, whether a diagram wider than
 * the pane is shown from its left. Returns the function that stops it.
 */
export function keepReadable(
  diagram: DiagramApi,
  xyflow: XYFlow,
  pane: HTMLElement,
  padding: number,
  fromLeft: () => boolean,
): () => void {
  const show = () => {
    const bounds = diagramBounds(
      xyflow.getNodesBounds(xyflow.getNodes()),
      xyflow.getEdges().flatMap((edge) => (edge.data ? [edge.data] : [])),
    );
    const readable = readableViewport(xyflow.getViewport(), bounds, pane.clientWidth, padding, fromLeft());
    if (readable) void xyflow.setViewport(readable);
  };
  show();
  // LikeC4 fits the diagram some time after these events (after a delay, then animated): the viewport it ends with is
  // the next other viewport LikeC4 records. A zoom the reader chooses by hand is left as it is.
  let refitting = false;
  const refit = () => {
    refitting = true;
  };
  const at = ({ x, y, zoom }: { x: number; y: number; zoom: number }) => `${x} ${y} ${zoom}`;
  let last = at(diagram.getContext().viewport);
  const subscription = diagram.actor.subscribe((snapshot) => {
    const viewport = at(snapshot.context.viewport);
    if (viewport === last) return;
    last = viewport;
    if (!refitting) return;
    refitting = false;
    show();
  });
  const size = () => `${pane.clientWidth} ${pane.clientHeight}`;
  let measured = size();
  const resized = new ResizeObserver(() => {
    if (size() === measured) return;
    measured = size();
    refit();
  });
  resized.observe(pane);
  // Captured: LikeC4 stops the double click from bubbling out of the diagram.
  pane.addEventListener("dblclick", refit, true);
  return () => {
    subscription.unsubscribe();
    resized.disconnect();
    pane.removeEventListener("dblclick", refit, true);
  };
}
