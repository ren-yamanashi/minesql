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
/** The ID of the transaction that made the table, which ended before that of the first rows. */
export const CREATED_ID = 80;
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
    here: `ブロック ${LIMIT} つ分。${LIMIT} つ目のブロックを書くと上限に達するので、書かない`,
  },
  {
    name: "行ログのメモリのブロック",
    real: "大きさをサーバーの設定ファイルで決める。記録は、大きさが中身で変わり、2 つのブロックにまたがることもある",
    here: `記録 ${BLOCK} 件でいっぱいになる`,
  },
  {
    name: "テーブルと行",
    real: "カラムは上限の数まで持て、データ型は VARCHAR、INT、VARBINARY の 3 つから選ぶ",
    here: `どちらも INT のカラム id と c だけで、主キーは id。id は ${KEY_STEP} から ${MAX_KEY} まで ${KEY_STEP} 刻み、c は 1 から ${MAX_VALUE} までの整数`,
  },
  {
    name: "作るインデックス",
    real: "1 つの ALTER TABLE で、いくつでも作れる。UNIQUE キーなら、重複するキーを見つけると失敗する",
    here: "カラム c のインデックスを 1 つ。UNIQUE にするかを、ステートメントで選ぶ",
  },
  {
    name: "作り直すテーブルのセカンダリインデックス",
    real: "作り直すテーブルのインデックスを、すべて新しいテーブルに作る。行ログの記録は、どのインデックスにも適用する",
    here: "カラム d と一緒に足す、カラム c の UNIQUE インデックスだけ。元のテーブルには、セカンダリインデックスは無い",
  },
  {
    name: "主キーの値を変える更新",
    real: "元の定義での主キーの値を変える更新は、行ログに、削除と挿入の 2 つの記録を書く",
    here: "省く。更新で変えられるのは c だけで、id は変えられない",
  },
  {
    name: "同じ行やエントリーがある、または無い適用",
    real: "挿入する行やエントリーが既にあれば、何もしない。取り除くエントリーが無いときも、何もしない",
    here: "起きない。走査は準備の段の Read View で読むので、行ログに書いた変更は、適用するまで B+Tree に入っていない",
  },
  {
    name: "UNIQUE インデックスを作る DDL での、c の値の重なり",
    real: "準備の段の前から値が重なっていても、DDL は失敗する。DDL が終わった後は、値が重なる変更がエラーになる",
    here: "行ログの適用で重なる場合だけを動かす。準備の段の前と、インデックスができた後は、値が重なる変更を選べない",
  },
  {
    name: "ほかのトランザクションが変える前の c の値",
    real: "変えたトランザクションがロールバックすると、変える前の値に戻る",
    here: "UNIQUE インデックスを作る DDL では、まだ終わっていないトランザクションが変えた行の、変える前の c の値を、ほかのトランザクションは選べない。ただし、テーブルを作り直す間は選べる",
  },
  {
    name: "足すカラム",
    real: "後の挿入と更新で、足したカラムにも値を入れられる",
    here: "カラム d の値は、どの行でも 0 のまま",
  },
  {
    name: "主キーを変えた後の DML",
    real: "テーブルを作り直した後も、行を変えられる",
    here: "省く。主キーを (c, id) に変え終えた後は、T1 と T2 は行を変えられない",
  },
  {
    name: "テーブルの別の名前",
    real: "作り直す間の新しいテーブルと、入れ替えた後の古いテーブルに、別の名前を付ける",
    here: "#sql-ib1 と #sql-ib2 にする。この 2 つの名前は、このシミュレーションで決めたもの",
  },
  {
    name: "削除の記録を適用するときの照合",
    real: "記録が持つトランザクション ID とロールバックポインタを、消す行のものと比べる",
    here: "省く。ロールバックポインタの値は、記録の中身にも出さない",
  },
  {
    name: "DDL ログを書くトランザクションの ID",
    real: "DDL のトランザクションとは別のトランザクションで、記録を挿入してコミットする",
    here: "その ID は描かない",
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
    here: "失敗するのは、行ログが上限に達したときと、行ログの適用で一意のキーが重なったときだけ。クラッシュした後の再生は「シミュレーション (DDL ログ)」で見る",
  },
  {
    name: "失敗したインデックスの片付け",
    real: "中止したインデックスは、テーブルを使う側がいなくなったら、内部形式から消す",
    here: "消さない。B+Tree を解放するステップで、作成の状態を中止して削除済みにし、そのまま残す",
  },
  {
    name: "走査、並べ替え、一括ロードのスレッド",
    real: "走査と構築を、複数のスレッドで並行して行う",
    here: "走査、並べ替え、一括ロードを、それぞれ 1 ステップで終える。その途中には、DML を挟めない。スレッドごとの範囲は「シミュレーション (インデックスの構築)」で見る",
  },
  {
    name: "ページ",
    real: "一括ロードは、ページを埋める割合に従って次のページに移り、リーフノードから順に上のレベルを組み立てる",
    here: "B+Tree は、リーフノードのエントリーの並びだけを描く。ページの区切りは「シミュレーション (インデックスの構築)」で見る",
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
    name: "DDL の途中の読み取り",
    real: "DDL の途中でも、テーブルを読める。読んだトランザクションが終わるまで、DDL は排他のメタデータロックを待つ",
    here: "省く。R がテーブルを読めるのは、DDL が終わった後だけ。DDL の途中では、ほかのテーブルを読んで Read View を作れる",
  },
  {
    name: "読み取りの結果",
    real: "インデックスを使えるなら、Read View から見えるバージョンの行を返す",
    here: "インデックスを使えるかの判定までを描く。どのバージョンの行を返すかは描かない",
  },
  {
    name: "R の分離レベル",
    real: "READ COMMITTED では、ステートメントごとに Read View を作り直す",
    here: "REPEATABLE READ だけ。最初の読み取りで作った Read View を、終わるまで使う",
  },
];
