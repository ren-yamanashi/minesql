/** The transactions that the reader operates, each the one of an internal session. */
export const NAMES = ["T1", "T2", "T3"] as const;
export type Name = (typeof NAMES)[number];

/** The row that every transaction uses. */
export const SHARED = 10;
/** The row that no transaction but its own uses. */
export const OWN_ROWS: Record<Name, number> = { T1: 20, T2: 30, T3: 40 };
export const ROWS = [SHARED, ...Object.values(OWN_ROWS)];
/** The space between a primary key and the next one. */
export const KEY_STEP = 10;

/** The first value that the counter gives out, a few steps before a multiple of WRITE_EVERY. */
export const FIRST_VALUE = 254;
export const WRITE_EVERY = 256;

/** The undo log records that the picture has room for in one transaction. */
export const MAX_RECORDS = 6;

/** What this page leaves out or fixes, against the specification. */
export const scaled: { name: string; real: string; here: string }[] = [
  {
    name: "トランザクションと行の数",
    real: "決まった数は無い",
    here: `トランザクションは 3 つ。行 10 は、どのトランザクションも使う。行 20 は T1 だけ、行 30 は T2 だけ、行 40 は T3 だけが使う。変更は、1 つのトランザクションで ${MAX_RECORDS} 件まで`,
  },
  {
    name: "ステートメント",
    real: "1 つのステートメントで、行を何件でも読み書きできる。DELETE も、UPDATE と同じ時点で読み書きに切り替わる",
    here: "1 つのステートメントは、行を 1 件だけ読むか、更新するか、挿入する。DELETE は省く。挿入した行は、後のステートメントでは使えず、行の最も新しいバージョンの並びにも出さない",
  },
  {
    name: "ステートメントの終わり",
    real: "ステートメントの処理が済むか、エラーになると、続けて終わりの処理をする",
    here: "処理が済んだところで止まる。そこで、ステートメントを終えるか、ステートメントだけを戻すかを、ボタンで選ぶ",
  },
  {
    name: "ステートメントの終わりに、ほかに行う処理",
    real: "制約の検査のロックを受け継ぐ印を消し、AUTO_INCREMENT のために予約した行の数を 0 に戻す",
    here: "省く。セーブポイントの記録と、BEGIN の外でのコミットだけを扱う",
  },
  {
    name: "分離レベル",
    real: "READ COMMITTED では、ステートメントの終わりに Read View を閉じる。READ COMMITTED の START TRANSACTION WITH CONSISTENT SNAPSHOT は、Read View を作らない",
    here: "REPEATABLE READ だけを扱う。Read View は、トランザクションの終わりまで残る",
  },
  {
    name: "BEGIN の前のコミット",
    real: "進行中のトランザクションがあれば、BEGIN を受け取った処理の中で、続けてコミットする",
    here: "コミットを始めたところで止まる。コミットのステップをボタンで進めると、最後のステップに続けて BEGIN の処理をする。START TRANSACTION WITH CONSISTENT SNAPSHOT も同じ",
  },
  {
    name: "DDL のトランザクションと、ストレージエンジンが内部で始めるトランザクション",
    real: "最初の操作が挿入のときと同じく、読み書きとして始まる",
    here: "省く。行の読み取り、更新、挿入で始まるトランザクションだけを扱う",
  },
  {
    name: "何も読み書きしないトランザクションの終わり",
    real: "BEGIN の直後にも、コミットとロールバックを指示できる",
    here: "トランザクションが未開始の間は、コミットとロールバックのボタンを押せない。BEGIN の中で未開始の間は、BEGIN のボタンも押せない",
  },
  {
    name: "行ロックの待ち",
    real: "待つ時間に上限がある。解放の後は、待っているロックを重みの順に付与する",
    here: "行 10 だけで待つ。待つ時間は数えず、タイムアウトのボタンを押したときに上限を越える。待ち始めた順に付与する。待っている間は、タイムアウトのほかに、そのトランザクションを操作できない。付与の順は、ロックのシミュレーションで示す",
  },
  {
    name: "ロック待ちのタイムアウトで戻す範囲",
    real: "既定では、待っていたステートメントだけを戻す。トランザクション全体を戻すかは、サーバーの設定ファイルの値で決まる",
    here: "既定のとおり、ステートメントだけを戻す",
  },
  {
    name: "デッドロック",
    real: "犠牲者を選び、そのトランザクション全体を戻す",
    here: "デッドロックになるステートメントは、ボタンを押せない。犠牲者を選んで全体を戻す動きは、ロックのシミュレーションで示す",
  },
  {
    name: "行ロックの数",
    real: "1 つの行ロックが、同じページの、同じモードと種類の複数のレコードのロックを表す",
    here: "レコード、モード、種類の組ごとに 1 つと数える",
  },
  {
    name: "重複キー、外部キーの違反、使えないインデックス",
    real: "エラーになったステートメントだけを戻す",
    here: "エラーは起きない。ステートメントだけを戻すのは、「今のステートメントだけを戻す」のボタンを押したとき",
  },
  {
    name: "挿入した行のロック",
    real: "挿入の前に、次のレコードのギャップが守られていれば待つ。ギャップロックのあるギャップに挿入すると、挿入したレコードもギャップロックを受け継ぐ",
    here: "トランザクションごとに違うギャップに挿入し、待たない。挿入したレコードが受け継ぐギャップロックは省く",
  },
  {
    name: "undo ログの割り当てと書き込み",
    real: "ロールバックセグメントから undo スロットとページを割り当て、undo ログレコードを書く",
    here: "行を変える時点に含める。どちらの種類の undo ログを持つかと、undo ログレコードの番号だけを示す",
  },
  {
    name: "変更を戻す処理",
    real: "undo ログレコードを 1 件ずつ読み、行を戻す。暗黙のロックは、レコードを戻す直前に 1 件ずつ通常の行ロックに変える",
    here: "戻す undo ログレコードを、すべて 1 つの時点で戻す。暗黙のロックを変える時点も 1 つにまとめる",
  },
  {
    name: "パージ",
    real: "どの Read View からも要らなくなった undo ログを消す",
    here: "省く。トランザクション番号の下限は、値だけを示す",
  },
  {
    name: "redo ログの同期",
    real: "ほかのトランザクションの分とまとめて、1 回で同期されることがある (グループコミット)",
    here: "同期のステップを進めたときだけ済む。トランザクションごとに同期する",
  },
  {
    name: "ID のカウンタの始まり",
    real: "ページに書いた値に 2 × 256 を足した値から始める",
    here: `少ない操作で ${WRITE_EVERY} に届くように、最初は ${FIRST_VALUE} から始め、ページにも ${FIRST_VALUE} が書いてあるものとする。クラッシュして起動した後は、ページの値に 2 × ${WRITE_EVERY} を足した値から始める`,
  },
  {
    name: "ID から引く表",
    real: "ID で、いくつかの区画に分ける",
    here: "区画に分けずに示す",
  },
  {
    name: "接続の切断",
    real: "接続が切れると、進行中のトランザクションを全体で戻す",
    here: "進行中のトランザクションがあるときだけ、接続を切れる。行ロックを待っている間は切れない。待ちの終わったステートメントの続きを進める前と、コミットかロールバックの途中も切れない。全体のロールバックは、ボタンで 1 ステップずつ進める",
  },
  {
    name: "クラッシュ、起動",
    real: "起動時に、カウンタの値を戻し、未完了のトランザクションを復元する",
    here: "どのトランザクションも未開始で、コミットかロールバックの途中でもないときだけ、クラッシュして起動できる。未完了のトランザクションの復元は、クラッシュリカバリのシミュレーションで示す。クラッシュの前にページへ書いたカウンタの値は、ディスクに届いているものとする",
  },
];
