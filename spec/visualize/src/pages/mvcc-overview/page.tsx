import { FigureMap } from "../redo-overview/figure-map";
import { mvccLevels } from "./levels";
import { partTexts } from "./parts";

/** The versions of a row between what reads them and what removes them, as a map that opens box by box. */
export default function MvccOverviewPage() {
  return <FigureMap map={mvccLevels} texts={partTexts} />;
}
