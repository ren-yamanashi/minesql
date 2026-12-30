import { FigureMap } from "../redo-overview/figure-map";
import { undoLevels } from "./levels";
import { partTexts } from "./parts";

/** The way of the value before a change as a map: coming closer to a box shows what is inside. */
export default function UndoOverviewPage() {
  return <FigureMap map={undoLevels} texts={partTexts} />;
}
