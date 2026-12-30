import { figureLevels } from "../redo-overview/figure-levels";
import { commitFigure } from "./figures/commit";
import { counterFigure } from "./figures/counter";
import { listFigure } from "./figures/list";
import { rollbackFigure } from "./figures/rollback";
import { savepointFigure } from "./figures/savepoint";
import { startFigure } from "./figures/start";
import { wholeFigure } from "./figures/whole";

/** Every place by the names of the boxes gone into, from the whole picture. */
export const transactionLevels = figureLevels(
  {
    "": { title: "全体", figure: wholeFigure },
    start: { title: "始まりと読み書きへの切り替え", figure: startFigure },
    counter: { title: "ID のカウンタ", figure: counterFigure },
    list: { title: "進行中の読み書きのトランザクションの一覧", figure: listFigure },
    savepoint: { title: "セーブポイント", figure: savepointFigure },
    commit: { title: "コミット", figure: commitFigure },
    rollback: { title: "ロールバック", figure: rollbackFigure },
  },
  { width: 1000, height: 560 },
);
