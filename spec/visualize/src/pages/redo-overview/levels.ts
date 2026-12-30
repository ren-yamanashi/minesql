import { figureLevels } from "./figure-levels";
import { blockFigure } from "./figures/block";
import { bufferFigure } from "./figures/buffer";
import { fileFigure } from "./figures/file";
import { filesFigure } from "./figures/files";
import { lsnFigure } from "./figures/lsn";
import { miniTransactionFigure } from "./figures/mini-transaction";
import { threadsFigure } from "./figures/threads";
import { wholeFigure } from "./figures/whole";

/** Every place by the names of the boxes gone into, from the whole picture. */
export const redoLevels = figureLevels(
  {
    "": { title: "全体", figure: wholeFigure },
    "mini-transaction": { title: "mini-transaction", figure: miniTransactionFigure },
    buffer: { title: "ログバッファ", figure: bufferFigure },
    "buffer/lsn": { title: "LSN", figure: lsnFigure },
    files: { title: "redo ログファイル", figure: filesFigure },
    "files/file": { title: "ファイル 1 本", figure: fileFigure },
    "files/file/block": { title: "ログブロック", figure: blockFigure },
    threads: { title: "バックグラウンドスレッド", figure: threadsFigure },
  },
  { width: 1000, height: 560 },
);
