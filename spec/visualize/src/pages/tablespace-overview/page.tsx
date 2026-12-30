import { FigureMap } from "../redo-overview/figure-map";
import { tablespaceLevels } from "./levels";
import { partTexts } from "./parts";

/** The files of the data as a map: coming closer to a file shows its pages, and then what manages them. */
export default function TablespaceOverviewPage() {
  return <FigureMap map={tablespaceLevels} texts={partTexts} />;
}
