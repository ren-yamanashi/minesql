import type { Box, Size } from "../../map/view";
import { href, type Route } from "../../route/route";
import { nest, type Opening } from "../overview/map/nest";
import type { Figure } from "./figure";
import { blockFigure } from "./figures/block";
import { bufferFigure } from "./figures/buffer";
import { fileFigure } from "./figures/file";
import { filesFigure } from "./figures/files";
import { lsnFigure } from "./figures/lsn";
import { miniTransactionFigure } from "./figures/mini-transaction";
import { threadsFigure } from "./figures/threads";
import { wholeFigure } from "./figures/whole";

/** The size at which the whole picture is drawn. */
export const size: Size = { width: 1000, height: 560 };

const AROUND = 16;

export const world: Box = {
  x: -AROUND,
  y: -AROUND,
  width: size.width + 2 * AROUND,
  height: size.height + 2 * AROUND,
};

/** What a place shows: its title and its picture. */
export type Level = { title: string; figure: Figure };

/** Every place by the names of the boxes gone into, from the whole picture. */
export const levels: Record<string, Level> = {
  "": { title: "全体", figure: wholeFigure },
  "mini-transaction": { title: "mini-transaction", figure: miniTransactionFigure },
  buffer: { title: "ログバッファ", figure: bufferFigure },
  "buffer/lsn": { title: "LSN", figure: lsnFigure },
  files: { title: "redo ログファイル", figure: filesFigure },
  "files/file": { title: "ファイル 1 本", figure: fileFigure },
  "files/file/block": { title: "ログブロック", figure: blockFigure },
  threads: { title: "バックグラウンドスレッド", figure: threadsFigure },
};

export type At = { place: string[] };

const keyOf = ({ place }: At): string => place.join("/");

export const levelOf = (place: readonly string[]): Level => levels[place.join("/")];

/** The boxes of the picture of a place that open, which the picture itself names. */
const openingsOf = ({ place }: At): Opening<At>[] =>
  levelOf(place).figure.boxes.flatMap(({ opens, x, y, width, height }) =>
    opens === undefined ? [] : [{ at: { place: [...place, opens] }, box: { x, y, width, height } }],
  );

export const panels = nest<At>({ world, roots: openingsOf({ place: [] }), openingsOf, keyOf });

/** The panel that the place names, or the last one on the way to it that is there. */
export const panelAt = (place: readonly string[]) =>
  panels.panelAt(place.map((_, at) => place.slice(0, at + 1).join("/")));

export const placeOf = (route: Route): string[] =>
  (route.params.get("at") ?? "").split("/").filter((name) => name !== "");

export const placeHref = (route: Route, place: readonly string[] = []): string =>
  href(route.page, { at: place.length === 0 ? undefined : place.join("/") });
