/** The blocks of the pool, where MySQL has 8192 by default (128 MiB). */
export const BLOCKS = 14;
/** The pages of the data file that the reader can ask for. */
export const PAGES = 16;

/** The length of the LRU list from which it has a midpoint (512 in MySQL). */
export const OLD_MIN_LENGTH = 6;
export const OLD_RATIO = 378;
export const OLD_RATIO_DIV = 1024;
/** The blocks that the New Sublist keeps (5 in MySQL). */
export const NEW_MIN = 2;
/** The seconds since the first access after which a block of the Old Sublist is promoted. */
export const OLD_SECONDS = 1;

/** The blocks at the tail that a thread scans for a clean one in its first attempt (100 in MySQL). */
export const SCAN = 3;
/** The blocks at the tail that the page cleaner looks at in one round (1024 in MySQL). */
export const CLEANER_DEPTH = 3;
/** The length of the LRU list at which the page cleaner stops taking blocks from its tail (256 in MySQL). */
export const LRU_MIN = 3;
/** The pages that the page cleaner writes from the flush list in one round, which MySQL calculates. */
export const TARGET = 2;

/** The pages of a unit of the linear read-ahead, which the Old Sublist has to have room for (64 in MySQL with 8192 blocks). */
export const AHEAD_UNIT = 4;
/** The misses in a unit up to which the linear read-ahead still reads (8 in MySQL by default). */
export const AHEAD_MISSES = 1;

/** The part of the LRU list, from its head, whose page IDs the shutdown writes to the dump file. */
export const DUMP_PERCENT = 25;

export const FIRST_LSN = 100;
/** How far one change of a page moves the LSN. */
export const LSN_STEP = 10;

/** The evictions since a block of the New Sublist went to the head after which an access moves it there again. */
export const MOVE_AFTER = Math.floor((BLOCKS * (OLD_RATIO_DIV - OLD_RATIO)) / (OLD_RATIO_DIV * 4));

/** The values this page makes smaller than those of the specification, to show on the page. */
export const scaled: { name: string; real: string; here: string }[] = [
  { name: "ブロックの数", real: "8192 (128 MiB)", here: `${BLOCKS}` },
  { name: "境目 (midpoint) を置き始める LRU リストの長さ", real: "512", here: `${OLD_MIN_LENGTH}` },
  { name: "境目を動かす、Old Sublist の長さの目標からのずれ", real: "20 を超えたら", here: "ずれたらすぐ" },
  { name: "New Sublist に残すブロックの数", real: "5", here: `${NEW_MIN}` },
  { name: "空きブロックを探して LRU の末尾から走査する数 (1 回目)", real: "100", here: `${SCAN}` },
  { name: "ページクリーナーが LRU の末尾から見る深さ", real: "1024", here: `${CLEANER_DEPTH}` },
  { name: "ページクリーナーが末尾から見るのを止める LRU リストの長さ", real: "256 以下", here: `${LRU_MIN} 以下` },
  { name: "フラッシュリストから書き出す目標のページ数", real: "計算式で決める", here: `${TARGET} に固定` },
  { name: "先読みの単位", real: "64 ページ (ブロックが 8192 個のとき)", here: `${AHEAD_UNIT} ページ` },
  { name: "先読みで許す外れの数", real: "8 (閾値が既定の 56 のとき)", here: `${AHEAD_MISSES}` },
];
