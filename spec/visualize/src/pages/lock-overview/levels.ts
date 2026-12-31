import { figureLevels } from "../redo-overview/figure-levels";
import { deadlockFigure } from "./figures/deadlock";
import { implicitFigure } from "./figures/implicit";
import { kindsFigure } from "./figures/kinds";
import { moveFigure } from "./figures/move";
import { pathFigure } from "./figures/path";
import { queueFigure } from "./figures/queue";
import { statementsFigure } from "./figures/statements";
import { tableFigure } from "./figures/table";
import { threadFigure } from "./figures/thread";
import { weightFigure } from "./figures/weight";
import { wholeFigure } from "./figures/whole";

/** Every place by the names of the boxes gone into, from the whole picture. */
export const lockLevels = figureLevels(
  {
    "": { title: "全体", figure: wholeFigure },
    statements: { title: "ステートメントが取るロック", figure: statementsFigure },
    kinds: { title: "行ロックの種類", figure: kindsFigure },
    path: { title: "要求がたどる先", figure: pathFigure },
    "path/table": { title: "ロックテーブル", figure: tableFigure },
    "path/implicit": { title: "暗黙のロック", figure: implicitFigure },
    "path/queue": { title: "待機キュー", figure: queueFigure },
    "path/thread": { title: "バックグラウンドスレッド", figure: threadFigure },
    "path/thread/deadlock": { title: "デッドロックの検出", figure: deadlockFigure },
    "path/thread/weight": { title: "重み", figure: weightFigure },
    "path/move": { title: "付け替えと受け継ぎ", figure: moveFigure },
  },
  { width: 1240, height: 650 },
);
