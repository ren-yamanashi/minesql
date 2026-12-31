/** The pages of an extent. */
export const EXTENT = 8;
/** The frag pages that a segment may have. */
export const FRAG_LIMIT = 4;
/** The extents whose descriptors one descriptor page holds. */
export const DESCRIPTOR_EXTENTS = 4;
/** The extents that one fill adds to the FREE list at most. */
export const FILL_EXTENTS = 4;
/** The size in extents from which the file grows by more than one extent at a time, and by how many. */
export const LARGE_EXTENTS = 4;
export const LARGE_GROWTH = 4;
/** The percent of the reserved pages under which the unused pages of a segment must be for it to own another extent. */
export const RESERVE_FACTOR = 12.5;
/** The extents that an operation reserves for itself when nobody reserved them. */
export const SINGLE_RESERVE = 2;
/** The pages that an operation is taken to need in a tablespace smaller than an extent. */
export const SMALL_RESERVE = 2;
/** The size in extents that the disk has room for. */
export const DISK_EXTENTS = 12;

/** What this page leaves out or fixes, against the specification. */
export const scaled: { name: string; real: string; here: string }[] = [
  { name: "extent のページ数", real: "64", here: `${EXTENT}` },
  { name: "1 つの segment が持てる frag ページの数", real: "32", here: `${FRAG_LIMIT}` },
  {
    name: "1 枚の記述子ページが受け持つ範囲",
    real: "16384 ページ (256 extent)",
    here: `${DESCRIPTOR_EXTENTS * EXTENT} ページ (${DESCRIPTOR_EXTENTS} extent)`,
  },
  {
    name: "1 回に 4 extent ずつ伸ばし始める大きさ",
    real: "32 extent (32 MiB)",
    here: `${LARGE_EXTENTS} extent`,
  },
  {
    name: "extent ではなくページ数で予約を確かめる条件",
    real: "テーブルスペースが 64 ページ未満で、要るページ数が 32 未満",
    here: `テーブルスペースが ${EXTENT} ページ未満で、要るページ数が ${EXTENT / 2} 未満。要るページ数は、いつも ${SMALL_RESERVE} として扱う`,
  },
  {
    name: "予約の割合",
    real: "innodb_segment_reserve_factor の値。既定は 12.5 で、範囲は 0.03〜40。サーバーの設定ファイルの値で持つ",
    here: `${RESERVE_FACTOR} で、変えられない`,
  },
  {
    name: "B+Tree を消す操作",
    real: "segment を、1 回の操作で 1 extent か frag ページ 1 つずつ解放する",
    here: "ボタンで、リーフノード用の segment を解放したところで止められる。止めた後は、ページの要求、ページの解放、extent の予約を行えない",
  },
  {
    name: "ディスクの空き",
    real: "ファイルを伸ばせるかは、ディスクの空きで決まる",
    here: `ファイルは ${DISK_EXTENTS} extent まで伸ばせる。ボタンで、伸ばせない状態に切り替えられる`,
  },
  {
    name: "ページの中身と B+Tree の形",
    real: "B+Tree が、ノードの分割やマージのときにページを要求し、解放する",
    here: "読者が、要求するヒントと方向、解放するページを選ぶ。ルートページは選べない",
  },
  {
    name: "テーブルスペースのラッチ",
    real: "空きを変える操作が、入口で排他で取る",
    here: "省く。操作は 1 つずつ行う",
  },
  {
    name: "予約の種類",
    real: "通常、undo、片付け",
    here: "undo は省く。残しておく数が通常より少ないだけで、流れは同じ",
  },
  {
    name: "予約した extent を戻す時点",
    real: "予約した操作が終わるとき",
    here: "ボタンを押したとき。それまでの要求は、予約した操作の一部として扱う",
  },
  {
    name: "同時に予約する操作の数",
    real: "複数の操作が、予約済みの数に足して予約する",
    here: "1 つ。予約した操作が終わるまで、次の予約はできない",
  },
];
