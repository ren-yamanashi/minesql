import { FigureMap } from "../redo-overview/figure-map";
import { lockLevels } from "./levels";
import { partTexts } from "./parts";

/** The tables of the row locks, and the way of a request for one, as a map: coming closer to a box shows what is inside. */
export default function LockOverviewPage() {
  return <FigureMap map={lockLevels} texts={partTexts} />;
}
