/** The pages of 1 MiB, with pages of 16 KB. An extent is 1 MiB. */
export const MIB = 64;
/** The pages of the file of a new table. */
export const INITIAL_PAGES = 5;
/** The page of the first inode page of a tablespace. */
export const INODE_PAGE = 1;
/** The used pages of a segment under which it takes frag pages. */
export const FRAG_LIMIT = 32;
/** The flags of the tablespace of a table whose row format is DYNAMIC. */
export const TABLE_FLAGS = 0x0021;
/** The ID of the table that the simulation starts with, which is the largest one assigned by then. */
export const FIRST_ID = 5;
export const SHARED_ID = 0xfffffffe;
/** The size in MiB from which a file of a table grows by 4 extents at a time. */
export const LARGE_MIB = 32;
/** The MiB by which the system tablespace grows at a time. */
export const SYSTEM_GROWTH = 64;
/** The width for undo tablespaces in MiB: the first one, which is the least, and the most. */
export const UNDO_WIDTH = 16;
export const UNDO_WIDTH_MOST = 256;
/** The milliseconds since the extension before under which the width for undo tablespaces doubles. */
export const QUICK = 100;
/** The size in MiB over which the simulation extends a file no more, to keep the numbers short. */
export const MOST_MIB = 2048;

/** What this page leaves out or fixes, against the specification. */
export const scaled: { name: string; real: string; here: string }[] = [
  {
    name: "ディレクトリ",
    real: "データのホームディレクトリ、undo のディレクトリ、走査に足すディレクトリを、サーバーの設定ファイルで変えられる",
    here: "どれも既定のままで、すべてのファイルがデータディレクトリにある",
  },
  {
    name: "スキーマとテーブル",
    real: "いくつでも作れる",
    here: "スキーマ shop に、テーブル a、b、c を作れる。インデックスは 1 つか 2 つ",
  },
  {
    name: "メモリ上の最大値",
    real: "新しいテーブルスペースの ID は、ディクショナリヘッダーの最大値とメモリ上の最大値の大きい方から決める",
    here: "メモリ上の最大値が、ディクショナリヘッダーの最大値を超える場面は無い。ディクショナリヘッダーの最大値だけを描く",
  },
  {
    name: "ID を振れない場合",
    real: "振った ID が予約の範囲に入れば、テーブルの作成をエラーにする",
    here: "予約の範囲に届くほどは作れない",
  },
  {
    name: "DDL ログ",
    real: "テーブルの作成と削除は、ファイルの削除のほかに、B+Tree の解放なども記録する。記録には種類と ID がある",
    here: "ファイルの削除の記録だけを、パスで描く。DDL の途中のクラッシュとロールバックは、DDL のシミュレーションで動かす",
  },
  {
    name: "segment を作れない場合",
    real: "最初のページを割り当てられなければ、確保した inode を未使用に戻す",
    here: "5 ページのファイルに、インデックス 2 つまでのルートページが収まるので、割り当てはいつも成功する",
  },
  {
    name: "ファイルを伸ばすきっかけ",
    real: "空きの extent が足りなくなったときに伸ばす",
    here: "読者が、伸ばす操作を選ぶ。テーブルごとのテーブルスペースの伸長は、ページの割り当てと解放のシミュレーションで動かす",
  },
  {
    name: "undo テーブルスペースの最初の伸長",
    real: "前に伸ばしてからの時間で、undo 用の幅を変える",
    here: "起動してから最初の伸長は、前に伸ばしてから 100 ミリ秒以上たっているものとする",
  },
  {
    name: "ゼロを書くかの設定と、伸ばす幅の設定",
    real: "サーバーの設定ファイルで変えられる",
    here: "どちらも既定の値で、確保した領域にはゼロを書く",
  },
  {
    name: "伸ばせる大きさ",
    real: "ディスクに空きがある限り伸ばせる",
    here: `${MOST_MIB} MiB を超えるところまでは伸ばさない`,
  },
];
