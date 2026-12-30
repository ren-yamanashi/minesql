import { FigureMap } from "../redo-overview/figure-map";
import { recoveryLevels } from "./levels";
import { partTexts } from "./parts";

/** The steps of a startup as a map: coming closer to a step shows what is inside. */
export default function RecoveryOverviewPage() {
  return <FigureMap map={recoveryLevels} texts={partTexts} />;
}
