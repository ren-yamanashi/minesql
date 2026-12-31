import { type FigureLevels, figureLevels } from "../redo-overview/figure-levels";
import { applyFigure } from "./figures/apply";
import { finishFigure } from "./figures/finish";
import { judgeFigure } from "./figures/judge";
import { listFigure } from "./figures/list";
import { repairFigure } from "./figures/repair";
import { shutdownFigure } from "./figures/shutdown";
import { transactionsFigure } from "./figures/transactions";
import { DEFAULT_SETTING, type StartupSetting, wholeOf } from "./figures/whole";

/** Every place by the names of the boxes gone into, from the whole picture. */
export const recoveryLevels = figureLevels(
  {
    "": { title: "全体", figure: wholeOf(DEFAULT_SETTING) },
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

/**
 * The places with the whole picture of a startup with the values.
 * The panels stay the same ones, since the map would fly back to its place for new ones.
 */
export function recoveryLevelsOf(setting: StartupSetting): FigureLevels {
  const levels = { ...recoveryLevels.levels, "": { title: "全体", figure: wholeOf(setting) } };
  return { ...recoveryLevels, levels, levelOf: (place) => levels[place.join("/") as keyof typeof levels] };
}
