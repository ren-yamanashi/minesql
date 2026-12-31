import { describeFigures } from "../redo-overview/testing/figure-checks";
import { transactionLevels } from "./levels";
import { partTexts } from "./parts";

describeFigures(transactionLevels, partTexts, ["start"]);
