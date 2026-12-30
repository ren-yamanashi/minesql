import { FigureMap } from "./figure-map";
import { redoLevels } from "./levels";
import { partTexts } from "./parts";

/** The way of a change to the disk as a map: coming closer to a box of it shows what is inside. */
export default function RedoOverviewPage() {
  return <FigureMap map={redoLevels} texts={partTexts} />;
}
