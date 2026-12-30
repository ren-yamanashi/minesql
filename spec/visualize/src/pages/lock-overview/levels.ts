import { figureLevels } from "../redo-overview/figure-levels";
import { deadlockFigure } from "./figures/deadlock";
import { implicitFigure } from "./figures/implicit";
import { kindsFigure } from "./figures/kinds";
import { moveFigure } from "./figures/move";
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
    kinds: { title: "行ロックの種類", figure: kindsFigure },
    statements: { title: "ステートメントが取るロック", figure: statementsFigure },
    table: { title: "ロックテーブル", figure: tableFigure },
    implicit: { title: "暗黙のロック", figure: implicitFigure },
    queue: { title: "待機キュー", figure: queueFigure },
    thread: { title: "バックグラウンドスレッド", figure: threadFigure },
    "thread/deadlock": { title: "デッドロックの検出", figure: deadlockFigure },
    "thread/weight": { title: "重み", figure: weightFigure },
    move: { title: "付け替えと受け継ぎ", figure: moveFigure },
  },
  { width: 1000, height: 560 },
);
