import { figureLevels } from "../redo-overview/figure-levels";
import { endFigure } from "./figures/end";
import { logFigure } from "./figures/log";
import { recordFigure } from "./figures/record";
import { rollbackFigure } from "./figures/rollback";
import { segmentFigure } from "./figures/segment";
import { wholeFigure } from "./figures/whole";

/** Every place by the names of the boxes gone into, from the whole picture. */
export const undoLevels = figureLevels(
  {
    "": { title: "全体", figure: wholeFigure },
    segment: { title: "ロールバックセグメント", figure: segmentFigure },
    log: { title: "undo ログ", figure: logFigure },
    record: { title: "undo ログレコード", figure: recordFigure },
    rollback: { title: "ロールバック", figure: rollbackFigure },
    end: { title: "トランザクションの終わり", figure: endFigure },
  },
  { width: 1000, height: 560 },
);
