import type { ScaledItem } from "../ddl-log-operate/explanation";

/** The transactions of the DML, which the reader operates. */
export const NAMES = ["T1", "T2"] as const;
export type Name = (typeof NAMES)[number];

/** The primary keys and the values of the rows that the page starts with. */
export const FIRST_ROWS = [
  [10, 45],
  [20, 15],
  [30, 35],
  [40, 25],
] as const;
/** The transaction ID on the first rows, whose transaction ended long ago. */
export const OLD_ID = 90;
export const FIRST_ID = 101;

/** The space between a primary key and the next one. */
export const KEY_STEP = 10;
export const MAX_KEY = 80;
export const MAX_VALUE = 99;

/** The records of the row log that a block of the memory holds. */
export const BLOCK = 2;
/** The blocks at which the temporary file of the row log reaches its limit. */
export const LIMIT = 4;

/** What this page leaves out or fixes, against the specification. */
export const scaled: readonly ScaledItem[] = [
  {
    name: "行ログの一時ファイルの上限",
    real: "128 MiB が既定で、サーバーの設定ファイルで変えられる",
    here: `ブロック ${LIMIT} つ分。${LIMIT} つ目のブロックを書くと上限に達するので、書かずに、作るインデックスに破損の印を付ける`,
  },
  {
    name: "行ログのメモリのブロック",
    real: "大きさをサーバーの設定ファイルで決める。記録は、大きさが中身で変わり、2 つのブロックにまたがることもある",
    here: `記録 ${BLOCK} 件でいっぱいになる`,
  },
  {
    name: "テーブルと行",
    real: "カラムの数も型も自由に決められる",
    here: `主キー id と、インデックスを作るカラム c だけ。id は ${KEY_STEP} から ${MAX_KEY} まで ${KEY_STEP} 刻み、c は 1 から ${MAX_VALUE} までの整数で、NULL は入れない`,
  },
  {
    name: "作るインデックス",
    real: "1 つの ALTER TABLE で、いくつでも作れる。UNIQUE キーなら、重複するキーを見つけると失敗する",
    here: "カラム c の、UNIQUE でないインデックスを 1 つ。ほかのセカンダリインデックスは無い",
  },
  {
    name: "ほかの INPLACE",
    real: "テーブルを作り直す INPLACE では、クラスタ化インデックスへの変更を行ログに書き、コミットの段で新旧のテーブルを入れ替える",
    here: "省く。テーブルを作り直さない",
  },
  {
    name: "他のトランザクションの書き込みを止める指定",
    real: "書き込みを止めて行うときは、行ログを割り当てず、一括ロードの印も書かない",
    here: "省く。書き込みを止めない",
  },
  {
    name: "メタデータロックの待ち",
    real: "DDL は、テーブルを使っているトランザクションが終わるまで、排他のメタデータロックを待つ",
    here: "待つ様子は描かない。準備とコミットの段には、ほかのトランザクションがすべて終わってから進める",
  },
  {
    name: "DDL の途中で止まる場合",
    real: "DDL の取り消しやクラッシュでも、途中で止まる",
    here: "失敗するのは、行ログが上限に達したときだけ。クラッシュは「シミュレーション (DDL ログ)」で見る",
  },
  {
    name: "失敗したインデックスの片付け",
    real: "中止したインデックスは、テーブルを使う側がいなくなったら、内部形式から消す",
    here: "消さない。B+Tree を解放するステップで、作成の状態を中止して削除済みにし、そのまま残す",
  },
  {
    name: "走査、並べ替え、一括ロードのスレッド",
    real: "走査と構築を、複数のスレッドで並行して行う",
    here: "走査、並べ替え、一括ロードを、それぞれ 1 ステップで終える。その途中には、DML を挟めない",
  },
  {
    name: "ページ",
    real: "一括ロードは、ページを埋める割合に従って次のページに移り、リーフノードから順に上のレベルを組み立てる",
    here: "B+Tree は、リーフノードのエントリーの並びだけを描く。ページの区切りは描かない",
  },
  {
    name: "構築の一時ファイル",
    real: "メモリがいっぱいになるたびと、走査の終わりに、並べ替えたエントリーを一時ファイルに書き、後で並びをマージする",
    here: "集めたエントリーを、集めた順のまま 1 つの並びで描き、マージのステップで並べ替える。並びのマージは「シミュレーション (インデックスの構築)」で見られる",
  },
  {
    name: "行ログを適用する単位",
    real: "一時ファイルのブロックを順に適用する。最後のメモリのブロックは、DML を待たせて適用する",
    here: "ボタンを押すたびに、1 つのブロックを適用する。DML を挟めるのは、ブロックとブロックの間だけ",
  },
  {
    name: "行ロック",
    real: "別のトランザクションが変えた行を変えようとすると、行ロックを待つ",
    here: "待つ様子は描かない。まだ終わっていないトランザクションが変えた行は、ほかのトランザクションから変えられない",
  },
  {
    name: "パージ",
    real: "削除マークの付いたレコードとエントリーを、どの Read View からも見えなくなった後に消す",
    here: "省く。削除マークの付いた行は残り、同じ主キーで挿入すると、その行を使い直す",
  },
  {
    name: "読み取り",
    real: "作ったインデックスは、作ったトランザクションが Read View から見えるときだけ、読み取りに使える",
    here: "省く。SELECT は行わない",
  },
];
