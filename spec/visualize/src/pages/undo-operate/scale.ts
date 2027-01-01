/** The rows of the table by their primary keys, whether the table has them or not. */
export const ROWS = [10, 20, 30, 40, 50, 60, 70, 80] as const;
export type RowId = (typeof ROWS)[number];

/** The transactions that the reader operates, each the one of a session. */
export const SESSIONS = ["T1", "T2"] as const;
export type SessionId = (typeof SESSIONS)[number];

/** The rollback segments, one in each undo tablespace. */
export const SEGMENTS = [0, 1] as const;
export type SegmentId = (typeof SEGMENTS)[number];

/** The slots of a rollback segment, one fewer than two transactions with two undo logs each need. */
export const SLOTS = 3;
/** The cells of a page. A header of an undo log and an undo log record take one each. */
export const PAGE_CELLS = 8;
/** The used cells from which a page is too full to be kept for another transaction, which are 3/4 of it. */
export const FULL_CELLS = (PAGE_CELLS * 3) / 4;
/** The pages that one undo log can have. */
export const LOG_PAGES = 2;
/** The number of the first undo page of a tablespace. */
export const FIRST_PAGE = 10;

/** What this page leaves out or fixes, against the specification. */
export const scaled: { name: string; real: string; here: string }[] = [
  {
    name: "ロールバックセグメントと undo スロットの数",
    real: "undo テーブルスペースごとに 128 (既定)。スロットは 1024 (16 KB のページ)。空きのスロットが無ければエラーを返す",
    here: `undo テーブルスペースごとに 1 つ。スロットは ${SLOTS} つ`,
  },
  {
    name: "undo ページの大きさと、使用量",
    real: "ページは 16 KB。undo ログレコードの大きさは中身で決まる。入らなければ、空きを 0xFF で埋めてからページを足す。空のページにも入らなければ、エラーを返す",
    here: `1 ページは ${PAGE_CELLS} マス。undo ログヘッダーと undo ログレコードは、どれも 1 マス。使用量の 3/4 は ${FULL_CELLS} マス。埋める空きは残らない`,
  },
  {
    name: "undo ページのヘッダーと、undo ログの segment のヘッダー",
    real: "先頭ページの 86 バイト目より前にある。使用量に含める",
    here: "描かず、使用量に含めない",
  },
  {
    name: "ロールバックセグメントのヘッダー",
    real: "History List の undo ログのページ数の合計などを持つ",
    here: "描かない。ページ数を足すステップは、文だけで示す",
  },
  {
    name: "最初からある 3 行を挿入した undo ログ",
    real: "小さい undo ログなので、undo スロットに取っておく",
    here: "描かない。3 行のロールバックポインタが指すページは、画面に無い",
  },
  {
    name: "undo ログのページ数",
    real: "ロールバックセグメントの大きさの上限まで足せる",
    here: `1 つの undo ログは ${LOG_PAGES} ページまで。それより先は、変更のボタンを押せない`,
  },
  {
    name: "undo ページの番号",
    real: "空いているページを、テーブルスペースが割り当てる",
    here: `${FIRST_PAGE} から順に振り、解放したページの番号は使い直さない`,
  },
  {
    name: "ロールバックポインタの位置",
    real: "ページの先頭からのバイト数",
    here: "ページの何マス目か",
  },
  {
    name: "トランザクションとステートメントの始まり",
    real: "BEGIN で始め、最初の書き込みで読み書きになる。ステートメントは、SQL の 1 文",
    here: "最初の変更で始める。1 つのステートメントで、行を何回でも変えられる。ステートメントの途中でコミットすると、先にステートメントを終える",
  },
  {
    name: "変更がエラーになった後",
    real: "ステートメントか、トランザクション全体を戻す",
    here: "エラーを返すところで止まる。同じステートメントの前の変更は、「今のステートメントだけを戻す」のボタンを押すまで残る",
  },
  {
    name: "行の読み取り",
    real: "Consistent Read が、undo ログレコードから行の古いバージョンを作って読む",
    here: "省く。行を読む操作と Read View は無い",
  },
  {
    name: "戻した undo ログレコードを切り捨てる時点",
    real: "undo ログのページを 1 つ戻し終えるたびと、戻すレコードがなくなったときに切り捨てる",
    here: "戻し終えた後に、1 回だけ切り捨てる",
  },
  {
    name: "ほかのトランザクションが変えた行への変更",
    real: "行ロックが解放されるまで待つ",
    here: "待たない。変えたトランザクションが終わるまで、ボタンを押せない",
  },
  {
    name: "パージ",
    real: "コミットした更新 undo ログを読み、削除マークつきのレコードと、要らない undo ログを消す",
    here: "省く。History List は伸び続け、コミットした削除マークつきの行も残る",
  },
  {
    name: "削除マークつきに戻した行",
    real: "戻したバージョンを見る Read View が無ければ、レコードを消す",
    here: "判定せずに、残したままにする",
  },
  {
    name: "セカンダリインデックス",
    real: "ロールバックでは、クラスタ化インデックスより先に戻す",
    here: "省く。テーブルは、クラスタ化インデックスだけを持つ",
  },
  {
    name: "主キーを変える更新",
    real: "削除マークと挿入で行う",
    here: "省く。更新では、値だけを変える",
  },
  {
    name: "削除マークを含むかの印",
    real: "undo ログヘッダーに持ち、コミットで直す",
    here: "省く。undo ログヘッダーには、トランザクション ID とトランザクション番号だけを描く",
  },
  {
    name: "redo ログ",
    real: "undo ページの変更も記録する。コミットの最後に同期する",
    here: "省く。redo ログに記録するステップは、名前だけを示す",
  },
];
