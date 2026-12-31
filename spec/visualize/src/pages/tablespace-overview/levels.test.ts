import { describeFigures } from "../redo-overview/testing/figure-checks";
import { tablespaceLevels } from "./levels";
import { partTexts } from "./parts";

describeFigures(tablespaceLevels, partTexts, ["ddl/ids", "discovery/ids"]);
