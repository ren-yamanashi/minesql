import { FigureMap } from "../redo-overview/figure-map";
import { transactionLevels } from "./levels";
import { partTexts } from "./parts";

/** The life of a transaction as a map: coming closer to a box shows what is inside. */
export default function TransactionOverviewPage() {
  return <FigureMap map={transactionLevels} texts={partTexts} />;
}
