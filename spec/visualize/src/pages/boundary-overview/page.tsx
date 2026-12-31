import { FigureMap } from "../redo-overview/figure-map";
import { boundaryLevels } from "./levels";
import { partTexts } from "./parts";

/** What the server asks of the storage engine as a map: coming closer to a flow shows its order. */
export default function BoundaryOverviewPage() {
  return <FigureMap map={boundaryLevels} texts={partTexts} />;
}
