import { figureLevels } from "../redo-overview/figure-levels";
import { startupFigure } from "./figures/startup";
import { statementFigure } from "./figures/statement";
import { wholeFigure } from "./figures/whole";

/** Every place by the names of the boxes gone into, from the whole picture. */
export const boundaryLevels = figureLevels(
  {
    "": { title: "全体", figure: wholeFigure },
    statement: { title: "ステートメントの実行", figure: statementFigure },
    startup: { title: "起動とリカバリ", figure: startupFigure },
  },
  { width: 1100, height: 680 },
);
