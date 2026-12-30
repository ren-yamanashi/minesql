/** The redo log after which one more page becomes dirty. */
export const STEP = 16 * 1024;
/** The pages that one operation of the reader changes, which write 8 MiB of redo log. */
export const PAGES = 512;
/** The blocks of the buffer pool, which are in the LRU list or in the free list. */
export const BLOCKS = 8192;

export const IO_CAPACITY = 1000;
export const IO_CAPACITY_MAX = IO_CAPACITY * 2;
export const IDLE_PERCENT = 100;
/** The percent of dirty pages from which the page cleaner writes for them, and the percent to keep them under. */
export const DIRTY_LOW = 10;
export const DIRTY_HIGH = 90;
/** The percent for the redo log above which the request for pages follows the estimate from the LSN. */
export const BY_LSN_OVER = 30;

/** How far the flush list may be out of the order of the LSN. */
export const WINDOW = 2 * 1024 * 1024;
/** The seconds since the last checkpoint before which a busy server gets no check in a round that timed out. */
export const BUSY_SECONDS = 7;
export const CHECKPOINT_SECONDS = 1;

/** What this page leaves out or fixes, against the specification. */
export const scaled: { name: string; real: string; here: string }[] = [
  {
    name: "変更とダーティーページ",
    real: "1 つの変更が書く redo ログの量は、変更の中身で決まる。同じページを何度も変更できる",
    here: "redo ログ 16 KiB ごとに、別のページ 1 つがダーティーになる",
  },
  {
    name: "ログバッファからの書き込みと同期",
    real: "バックグラウンドスレッドが行う",
    here: "すぐに済むものとして扱う",
  },
  { name: "I/O 容量", real: "10000", here: `${IO_CAPACITY}` },
  { name: "平均を取る周の数", real: "30", here: "1" },
  {
    name: "ページクリーナーが LRU リストの末尾から行う書き出し",
    real: "空きブロックが足りなければ、1 周の中で書き出す",
    here: "空きブロックは足りているものとして、書き出さない",
  },
  {
    name: "ページクリーナーとチェックポイントのスレッド",
    real: "バックグラウンドで動き続ける",
    here: "ボタンを押したときだけ 1 周する。待ってから始める周は、時計を 1 秒進める",
  },
  {
    name: "ページの書き出し",
    real: "コピーをダブルライトファイルに書いてから、データファイルに書く",
    here: "1 つのステップにまとめる",
  },
  {
    name: "同期フラッシュを要求したチェックポイントのスレッド",
    real: "書き出しが終わるまで最長 1 秒待ってから、チェックポイントの LSN の候補を計算する",
    here: "待たずに計算する。書き出しは、次にページクリーナーが 1 周するときに行う",
  },
  {
    name: "起動後、最初に目標のページ数を決める周",
    real: "目標のページ数を 0 にする",
    here: "済んだところから始める",
  },
  {
    name: "動的メタデータ",
    real: "チェックポイントを書く前に、チェックポイントのスレッドが控えのテーブルに書く。その redo ログの大きさを余白に足す",
    here: "控えのテーブルへの書き込みは省き、余白は 0 として扱う",
  },
  {
    name: "サーバーに処理があるか",
    real: "サーバーの活動の回数で決める。ページクリーナーは、活動が止まった後の 1 周も、処理があるとみなす",
    here: "ページクリーナーは、前の 1 秒ごとの周より後に変更があったかで決める。チェックポイントのスレッドは、前に 1 秒待って始めた周より後に変更があったかで決める",
  },
  {
    name: "チェックポイントの要求と、redo ログファイルの容量の変更",
    real: "ほかの処理が要求し、容量は動かしながら変えられる",
    here: "省く",
  },
  {
    name: "書き込みのスレッドだけが使える残り 5% の容量",
    real: "使っている間は、新しい変更を始めるスレッドがすべて待つ",
    here: "省く。書き込みのスレッドは、この容量を使うところまで進まない",
  },
];
