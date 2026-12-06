import { isLikeC4ViewId, ReactLikeC4 } from "likec4:react";
import { nodeRenderers } from "../diagram/nodes.tsx";

interface JourneyMapProps {
  /** The LikeC4 view of the map. */
  viewId: string;
  /** What the map is, and that clicking it opens the overview. */
  label: string;
  onOpen: () => void;
}

/** The map of the relation in the whole, drawn as it is; clicking anywhere on it opens the overview. */
export function JourneyMap({ viewId, label, onOpen }: JourneyMapProps) {
  if (!isLikeC4ViewId(viewId)) return null;
  return (
    <div className="journey-map">
      <ReactLikeC4
        viewId={viewId}
        renderNodes={nodeRenderers}
        showNavigationButtons={false}
        controls={false}
        enableSearch={false}
        enableElementDetails={false}
        enableRelationshipDetails={false}
        pannable={false}
        zoomable={false}
        background="transparent"
        fitViewPadding={12}
      />
      {/* Over the diagram: LikeC4 takes the clicks on its elements and lines for its own. */}
      <button type="button" className="journey-map-open" aria-label={label} onClick={onOpen} />
    </div>
  );
}
