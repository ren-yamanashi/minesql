import type { ScaledItem } from "../ddl-log-operate/explanation";

/** The primary key id and the value of the column c of each row, in the order of the clustered index. */
export const ROWS = [
  [10, 48],
  [20, 12],
  [30, 84],
  [40, 36],
  [50, 72],
  [60, 24],
  [70, 60],
  [80, 16],
  [90, 96],
  [100, 52],
  [110, 28],
  [120, 68],
] as const;

export const PAGE_SIZE = 16384;
/** The free space of a page without records: the page less the headers, the trailer and the first two slots. */
export const EMPTY_FREE = 16252;

/** The sizes of a record that the reader chooses from, in bytes. */
export const SIZES = [500, 1500, 3060] as const;
export type Size = (typeof SIZES)[number];
/** The page number that a node pointer adds to the entry of a secondary index, in bytes. */
export const CHILD_SIZE = 4;
/** The size of a node pointer of a clustered index, which holds the primary key and not the row, in bytes. */
export const CLUSTERED_POINTER_SIZE = 20;

export const FILLS = [10, 50, 80, 100] as const;
export const MIN_FILL = 10;
export const MAX_FILL = 100;

/** The sizes of the memory of the build that the reader chooses from, as how many entries it holds. */
export const MEMORIES = [4, 6, 8] as const;
export type Memory = (typeof MEMORIES)[number];
/** How many indexes a build makes. */
export const INDEXES = 1;

export const ROOT_PAGE = 4;

/** What this page leaves out or fixes, against the specification. */
export const scaled: readonly ScaledItem[] = [
  {
    name: "構築に使うメモリの大きさ",
    real: "1 MiB が既定で、サーバーの設定ファイルで変えられる",
    here: `バイトの数でなく、入るエントリーの数で表し、${MEMORIES.join("、")} 件分から選ぶ`,
  },
  {
    name: "エントリーを集めるメモリの大きさ",
    real: "構築に使うメモリの大きさを、走査のスレッドの数と作るインデックスの数の積で割る。割った値がページの大きさより小さいときは、ページの大きさにする。それ以外は、割った値がごく小さいときを除いて、一時ファイルへの入出力のバッファーの分を引く",
    here: "同じ割り算をし、割った値をそのまま使う。エントリーの数で表すので、ページの大きさとは比べない",
  },
  {
    name: "スレッドの数",
    real: "走査のスレッドの数と、構築のスレッドの数を、別の設定で決める。構築のスレッドの数の既定は 4",
    here: "走査と構築を同じスレッドで行い、数は 1 か 2 から選ぶ。2 つのスレッドは、同じ量ずつ進む",
  },
  {
    name: "スレッドごとの走査の範囲",
    real: "どう分けるかは、仕様に書いていない",
    here: "行を、主キーの順に同じ数ずつ分ける",
  },
  {
    name: "テーブルと行",
    real: "行の数は自由に決められる。カラムは上限の数まで持て、データ型は VARCHAR、INT、VARBINARY の 3 つから選ぶ",
    here: `主キー id と、カラム c を持つ ${ROWS.length} 件の行。c の値は重複しない`,
  },
  {
    name: "レコードの大きさ",
    real: "カラムの値で決まり、レコードごとに違う",
    here: `どのレコードも、選んだ大きさ (${SIZES.join("、")} バイト) にそろえる。ノードポインタは、セカンダリインデックスでは選んだ大きさに子のページ番号の ${CHILD_SIZE} バイトを足し、クラスタ化インデックスでは ${CLUSTERED_POINTER_SIZE} バイトとする`,
  },
  {
    name: "ページ番号",
    real: "空いているページから割り当てる",
    here: `ルートのページを ${ROOT_PAGE} とし、割り当てた順に続きの番号を付ける`,
  },
  {
    name: "作るインデックス",
    real: "1 つの ALTER TABLE で、いくつでも作れる。テーブルを作り直すと、セカンダリインデックスも作る",
    here: "選んだ 1 つだけを作るので、メモリも 1 つのインデックスの分だけを持つ。UNIQUE キーで重複を見つける場合は省く",
  },
  {
    name: "構築の間の DML",
    real: "他のトランザクションの書き込みを止めないときは、変更を行ログに書き、後で適用する",
    here: "DML は無いとする。「シミュレーション (INPLACE)」で見る",
  },
  {
    name: "一時ファイルの読み書き",
    real: "ファイルのブロックの単位で読み書きする",
    here: "並べ替え済みのエントリーの並びを単位に描く。同じスレッドのマージの前後を、1 つのファイルとして描く",
  },
  {
    name: "フラッシュリストに入れる時点",
    real: "主キーの順が変わらない作り直しでは、メモリ 1 回分のエントリーを入れるたびに、まだ埋めているリーフノードのページもフラッシュリストに入れる",
    here: "リーフノードのページは、どの場合も、ページを終えたときに入れる",
  },
  {
    name: "ページの書き出し",
    real: "構築の途中でも、フラッシュリストのページを書き出すことがある",
    here: "構築の終わりに、すべてのページをまとめて書き出す",
  },
  {
    name: "redo ログ",
    real: "ほかの変更も書く",
    here: "一括ロードのページの割り当てと、一括ロードの印だけを出す",
  },
  {
    name: "他のトランザクションの書き込みを止める指定",
    real: "書き込みを止めて、テーブルを作り直さずにインデックスを作るときは、一括ロードの印を書かない",
    here: "省く。書き込みを止めない",
  },
  {
    name: "クラッシュ",
    real: "構築の途中でも、サーバーが止まることがある",
    here: "省く",
  },
];
