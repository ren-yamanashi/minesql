import { FigureMap } from "../redo-overview/figure-map";
import { lockLevels } from "./levels";
import { partTexts } from "./parts";

/** The way of a request for a row lock as a map: coming closer to a box shows what is inside. */
export default function LockOverviewPage() {
  return <FigureMap map={lockLevels} texts={partTexts} />;
}
