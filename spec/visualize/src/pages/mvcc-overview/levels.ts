import { figureLevels } from "../redo-overview/figure-levels";
import { historyFigure } from "./figures/history";
import { purgeFigure } from "./figures/purge";
import { readFigure } from "./figures/read";
import { truncateFigure } from "./figures/truncate";
import { viewFigure } from "./figures/view";
import { wholeFigure } from "./figures/whole";

/** Every place by the names of the boxes gone into, from the whole picture. */
export const mvccLevels = figureLevels(
  {
    "": { title: "全体", figure: wholeFigure },
    view: { title: "Read View", figure: viewFigure },
    read: { title: "Consistent Read", figure: readFigure },
    purge: { title: "パージ", figure: purgeFigure },
    history: { title: "History List から外す", figure: historyFigure },
    truncate: { title: "undo テーブルスペースの切り捨て", figure: truncateFigure },
  },
  { width: 1000, height: 560 },
);
