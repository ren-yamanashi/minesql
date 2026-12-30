import { FigureMap } from "../redo-overview/figure-map";
import { ddlLevels } from "./levels";
import { partTexts } from "./parts";

/** What a DDL writes and where, as a map: coming closer to a box shows what is inside. */
export default function DdlOverviewPage() {
  return <FigureMap map={ddlLevels} texts={partTexts} />;
}
