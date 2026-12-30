import { figureLevels } from "../redo-overview/figure-levels";
import { buildFigure } from "./figures/build";
import { inplaceFigure } from "./figures/inplace";
import { logFigure } from "./figures/log";
import { methodsFigure } from "./figures/methods";
import { rebuildFigure } from "./figures/rebuild";
import { wholeFigure } from "./figures/whole";

/** Every place by the names of the boxes gone into, from the whole picture. */
export const ddlLevels = figureLevels(
  {
    "": { title: "全体", figure: wholeFigure },
    methods: { title: "3 つの方式", figure: methodsFigure },
    log: { title: "DDL ログ", figure: logFigure },
    inplace: { title: "INPLACE", figure: inplaceFigure },
    "inplace/rebuild": { title: "テーブルを作り直す INPLACE", figure: rebuildFigure },
    build: { title: "インデックスの構築", figure: buildFigure },
  },
  { width: 1000, height: 560 },
);
