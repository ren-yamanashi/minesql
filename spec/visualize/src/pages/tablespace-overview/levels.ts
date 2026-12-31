import { figureLevels } from "../redo-overview/figure-levels";
import { createSegmentFigure } from "./figures/create-segment";
import { ddlFigure } from "./figures/ddl";
import { descriptorFigure } from "./figures/descriptor";
import { discoveryFigure } from "./figures/discovery";
import { extentFigure } from "./figures/extent";
import { idsFigure } from "./figures/ids";
import { pageFigure } from "./figures/page";
import { segmentFigure } from "./figures/segment";
import { spaceFigure } from "./figures/space";
import { systemFigure } from "./figures/system";
import { undoFigure } from "./figures/undo";
import { wholeFigure } from "./figures/whole";

/** Every place by the names of the boxes gone into, from the whole picture. */
export const tablespaceLevels = figureLevels(
  {
    "": { title: "全体", figure: wholeFigure },
    space: { title: "テーブルごとのテーブルスペース", figure: spaceFigure },
    "space/extent": { title: "extent", figure: extentFigure },
    "space/extent/descriptor": { title: "extent 記述子", figure: descriptorFigure },
    "space/segment": { title: "segment", figure: segmentFigure },
    "space/page": { title: "ページ", figure: pageFigure },
    system: { title: "システムテーブルスペース", figure: systemFigure },
    undo: { title: "undo テーブルスペース", figure: undoFigure },
    ddl: { title: "テーブルを作る、消す", figure: ddlFigure },
    "ddl/ids": { title: "テーブルスペース ID の範囲", figure: idsFigure },
    "ddl/segment": { title: "segment とルートページを作る", figure: createSegmentFigure },
    discovery: { title: "起動時の発見", figure: discoveryFigure },
    "discovery/ids": { title: "テーブルスペース ID の範囲", figure: idsFigure },
  },
  { width: 1000, height: 560 },
);
