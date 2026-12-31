/** The rows of the table by their primary keys, whether the table has them or not. */
export const ROWS = [10, 20, 30, 40] as const;
export type RowId = (typeof ROWS)[number];

/** The transactions that the reader operates, each the one of a session. */
export const SESSIONS = ["T1", "T2", "T3"] as const;
export type SessionId = (typeof SESSIONS)[number];

/** The rollback segments, one in each undo tablespace. */
export const SEGMENTS = [0, 1] as const;
export type SegmentId = (typeof SEGMENTS)[number];

/** The threads of the purge that the server is set to, the coordinator among them: the default with more than 16 CPUs. */
export const PURGE_THREADS = 4;

/** What this page leaves out or fixes, against the specification. */
export const scaled: { name: string; real: string; here: string }[] = [
  {
    name: "行とトランザクションの数",
    real: "決まった数は無い",
    here: "トランザクションは 3 つ。行は、主キーが 10、20、30、40 のものだけを扱う",
  },
  {
    name: "トランザクションの始め方",
    real: "BEGIN の外のステートメントは、1 つで 1 つのトランザクションになる。START TRANSACTION WITH CONSISTENT SNAPSHOT は、開始と同時に Read View を作る",
    here: "BEGIN で始めるトランザクションだけを扱う。どちらの始め方も省く",
  },
  {
    name: "ステートメント",
    real: "1 つのステートメントで、行を何件でも読み書きできる。ステートメントだけを戻すこともある",
    here: "1 つの操作を 1 つのステートメントとし、行を 1 件だけ読み書きする。ステートメントだけは戻さない",
  },
  {
    name: "ほかのトランザクションが変えた行への変更",
    real: "行ロックが解放されるまで待つ",
    here: "待たない。変えたトランザクションが終わるまで、変更のボタンを押せない",
  },
  {
    name: "コミットの途中のトランザクション",
    real: "Read View が持つトランザクション番号の下限は、トランザクションが持つ番号の一覧の最小の番号になる。一覧が空なら、空になった時点で次に払い出す番号になる",
    here: "コミットの途中に、ほかの操作は入らない。トランザクション番号の下限は、Read View を作った時点で次に払い出す値とする。パージが読む undo ログは変わらない",
  },
  {
    name: "セカンダリインデックス",
    real: "ページの最大のトランザクション ID で判定し、決まらなければクラスタ化インデックスを引き直す。パージは、要らないレコードを消す",
    here: "省く。テーブルは、クラスタ化インデックスだけを持つ",
  },
  {
    name: "主キーを変える更新と、ページ外のカラム",
    real: "主キーを変える更新は、削除マークと挿入で行う。ページ外のカラムを変えた更新は、パージの処理が要る",
    here: "省く。更新では、値だけを変える",
  },
  {
    name: "テーブルを作り直した後の undo ログレコード",
    real: "テーブル ID が違えば、1 つ前のバージョンは無いとする",
    here: "省く。テーブルは作り直さない",
  },
  {
    name: "ロールバックセグメントの数",
    real: "undo テーブルスペースごとに 128 (既定)",
    here: "undo テーブルスペースごとに 1 つ",
  },
  {
    name: "undo ページと undo スロット",
    real: "undo ログをページに置き、小さい undo ログは取っておいて使い直す。History List から外すときに、segment ごと解放するか、外すだけにするかを決める",
    here: "描かない。History List から外した undo ログは、画面から消す",
  },
  {
    name: "挿入 undo ログ",
    real: "ロールバックセグメントに置き、トランザクションの終わりに、解放するか、次のトランザクションのために取っておく",
    here: "描かない。書くステップと、ロールバックで使うステップは示す",
  },
  {
    name: "パージの列",
    real: "コーディネーターは、先頭のロールバックセグメントを列から取り出してから undo ログを読み、読み終えたら列に戻す",
    here: "読んでいる間も、ロールバックセグメントを列の先頭に描く",
  },
  {
    name: "undo ログレコードの場所",
    real: "ロールバックポインタは、undo テーブルスペース、ページ、ページの中の位置を持つ",
    here: "トランザクション ID と undo ログレコードの番号で指す",
  },
  {
    name: "ロールバックでの undo ログの切り捨て",
    real: "戻した undo ログレコードを、1 ページ戻し終えるたびに undo ログの末尾から切り捨てる",
    here: "1 件戻すたびに取り除く",
  },
  {
    name: "パージを始める時点",
    real: "バックグラウンドのスレッドが、続けて行う",
    here: "ボタンを押したときに、1 回だけ行う",
  },
  {
    name: "パージのスレッド",
    real: "コーディネーターを含めて 1〜32 本。1 回ごとに使う数を増減し、集めた undo ログレコードをその数に分ける",
    here: `設定の数は ${PURGE_THREADS} 本。最初の回は ${PURGE_THREADS} 本から増減し、History List の長さを 0 件と比べる。2 回目からは、前の回を始めたときの長さと比べる。どのスレッドがどの undo ログレコードを処理するかは示さず、1 件ずつ順に処理する`,
  },
  {
    name: "サーバーの処理",
    real: "パージが使うスレッドを減らすかを、前の回からサーバーに処理があったかで決める",
    here: "行の変更、コミット、ロールバックをサーバーの処理に数える。トランザクションの開始と読み取りは数えない",
  },
  {
    name: "パージが 1 回に集める量",
    real: "undo ページ 300 枚 (既定)。undo ログの途中で止まると、処理を済ませた分のページだけを空ける",
    here: "読める undo ログを、すべて読む。undo ログの途中では止まらない",
  },
  {
    name: "ワーカーに配る undo ログレコード",
    real: "次のページの最初の undo ログレコードも、パージの処理が要るかを確かめずに配る",
    here: "確かめずに配るのは、undo ログの最初の undo ログレコードだけ",
  },
  {
    name: "History List から外す間隔",
    real: "パージの 128 回 (既定) ごと",
    here: "パージの 1 回ごと",
  },
  {
    name: "undo テーブルスペースの切り捨て",
    real: "上限 (既定は 1 GiB) を超えた undo テーブルスペースを、初期の大きさに戻す",
    here: "省く。概要のページの図で示す",
  },
  {
    name: "redo ログ",
    real: "undo ページとデータのページの変更を記録し、コミットの最後に同期する",
    here: "省く。redo ログに記録するステップは、名前だけを示す",
  },
];
