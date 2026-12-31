import { figureLevels } from "../redo-overview/figure-levels";
import { applyFigure } from "./figures/apply";
import { finishFigure } from "./figures/finish";
import { judgeFigure } from "./figures/judge";
import { listFigure } from "./figures/list";
import { repairFigure } from "./figures/repair";
import { shutdownFigure } from "./figures/shutdown";
import { transactionsFigure } from "./figures/transactions";
import { wholeFigure } from "./figures/whole";

/** Every place by the names of the boxes gone into, from the whole picture. */
export const recoveryLevels = figureLevels(
  {
    "": { title: "全体", figure: wholeFigure },
    judge: { title: "判定", figure: judgeFigure },
    repair: { title: "ページの修復", figure: repairFigure },
    apply: { title: "redo ログの適用", figure: applyFigure },
    transactions: { title: "トランザクションの復元とロールバック", figure: transactionsFigure },
    "transactions/list": { title: "進行中の読み書きのトランザクションの一覧", figure: listFigure },
    finish: { title: "起動の終わり", figure: finishFigure },
    shutdown: { title: "正常終了", figure: shutdownFigure },
  },
  { width: 1000, height: 560 },
);
