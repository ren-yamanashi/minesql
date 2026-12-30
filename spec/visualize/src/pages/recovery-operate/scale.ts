/** The transactions that the reader operates. The number of one stands for its transaction ID. */
export const TRANSACTIONS = [1, 2, 3] as const;
export type TransactionId = (typeof TRANSACTIONS)[number];

/** The changes that one transaction can make. */
export const CHANGES = 4;

/** The LSN before any redo log record. */
export const FIRST_LSN = 1000;
/** The bytes of a redo log record. */
export const RECORD = 10;

/** What this page leaves out or fixes, against the specification. */
export const scaled: { name: string; real: string; here: string }[] = [
  {
    name: "ページ、行、トランザクションの数",
    real: "上限は、もっと大きい",
    here: `データページは 2 枚、行は 4 つ、トランザクションは ${TRANSACTIONS.length} つ。1 つのトランザクションの変更は ${CHANGES} 回まで`,
  },
  {
    name: "トランザクション ID",
    real: "始めた順に付く",
    here: "トランザクションの番号をそのまま使う。残ったトランザクションは、番号の大きい方から戻す",
  },
  {
    name: "redo ログレコードの大きさと、ログブロック",
    real: "中身で決まる。512 バイトのブロックに、ヘッダーとチェックサムがある",
    here: `どれも ${RECORD} バイトで、ログブロックは省く`,
  },
  {
    name: "mini-transaction の途中までの同期",
    real: "2 つ以上のログブロックにまたがる mini-transaction を、書く途中で止まると起きる",
    here: "ボタンで、redo ログレコード 1 つ分だけ進める",
  },
  {
    name: "OS のバッファ",
    real: "サーバーだけがクラッシュしたときは、OS のバッファに書いた分も残る",
    here: "省く。クラッシュで残るのは、同期が済んだ分だけになる",
  },
  {
    name: "コミットが待つ同期",
    real: "コミットは、redo ログの同期を要求して待つ",
    here: "コミットは待つだけになる。同期は、同期のボタン、ページの書き出し、正常終了のどれかで進む",
  },
  {
    name: "undo ログの割り当て",
    real: "undo スロットと undo ログのヘッダーの変更も、redo ログに記録する",
    here: "最初の undo ログレコードを書く redo ログレコードに含める",
  },
  {
    name: "「取っておく」undo ログ",
    real: "次のトランザクションが使い直す",
    here: "省く。トランザクションごとに、別の undo ページを使う",
  },
  {
    name: "戻し終えた undo ログレコード",
    real: "undo ログの末尾から切り捨てる",
    here: "省く。undo ページに残して見せる",
  },
  {
    name: "ページの書き出しとチェックポイント",
    real: "バックグラウンドで続く。チェックポイントの LSN の候補は、フラッシュリストの順の前後を許す幅を引いて決める",
    here: "ボタンを押したときだけ進む。幅は 0 として扱う",
  },
  {
    name: "ダブルライトファイル",
    real: "区画に分かれていて、前の書き出しのコピーも残ることがある",
    here: "直近の書き出しのコピーだけを持つ",
  },
  {
    name: "パージ",
    real: "動作中も、起動した後も続く",
    here: "正常終了の設定が 0 のときだけ進む",
  },
  {
    name: "ページをコピーで直す時点",
    real: "テーブルスペースを開くたびに比べる",
    here: "クラッシュリカバリが要ると判定した直後に、1 度で比べる",
  },
  {
    name: "ハッシュの大きさの上限",
    real: "上限を超えたら、集めた分をいったん適用する",
    here: "省く。上限を超えないものとして扱う",
  },
  {
    name: "行の挿入と削除",
    real: "挿入 undo ログと、削除マークの undo ログレコードがある",
    here: "省く。変更は、行の更新だけにする",
  },
  {
    name: "ディクショナリを変更していたトランザクションと、DDL ログ",
    real: "バックグラウンドでのロールバックより先に、トランザクションを戻し、DDL ログを再生する",
    here: "省く。そのステップを、該当するものが無いものとして通る",
  },
  {
    name: "動的メタデータ",
    real: "起動のときに、控えのテーブルに書く",
    here: "省く",
  },
];
