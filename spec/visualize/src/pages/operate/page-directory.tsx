import "./page-directory.css";

const INFIMUM = "下端レコード";
const SUPREMUM = "上端レコード";

/** The records of a node, split by the slot that owns them. The last record of each is the owner. */
const SLOTS = [[INFIMUM], ["10", "20", "30", "40"], ["50", "60", "70", "80"], ["90", "100", SUPREMUM]];
const FOUND = { slot: 2, record: "60" };

/** What the page directory and its slots are, with a node that has more records than those of the page. */
export function PageDirectoryExplanation() {
  return (
    <section className="operate-explanation">
      <h3>ページディレクトリとスロット</h3>
      <p>
        ノードの中のレコードは次のレコードへのつながりしか持たないので、それだけでは先頭から順に辿ることになる。
        <strong>ページディレクトリ</strong>は、途中のレコードから辿り始めるための、レコードの位置の一覧
      </p>
      <p>
        <strong>スロット</strong>は、その一覧の 1 つの欄。連続する 4〜8
        個のレコードを受け持ち、そのうち最後のレコードの位置を持つ
        (先頭のスロットは下端レコードだけ、末尾のスロットは上端レコードを含む 1〜8 個を受け持つ)
      </p>
      <p>例: 10 件のレコードがあるノードで、{FOUND.record} を探す</p>
      <ol className="directory-slots">
        {SLOTS.map((records, slot) => (
          <li key={records[0]} className={slot === FOUND.slot ? "is-found" : undefined}>
            <span className="directory-records">
              {records.map((record) => (
                <span key={record} className={record === FOUND.record ? "is-found" : undefined}>
                  {record}
                </span>
              ))}
            </span>
            <span className="directory-slot">スロット {slot}</span>
          </li>
        ))}
      </ol>
      <ol className="directory-steps">
        <li>
          <strong>二分探索</strong>: スロットが指すレコードのキーと比べて、範囲を半分ずつ絞る。{FOUND.record} は 40
          より大きく 80 以下なので、スロット {FOUND.slot} が受け持つ区間にある
        </li>
        <li>
          <strong>線形に辿る</strong>: その区間のレコードを、前から 1 つずつ比べる。50、60 の順に比べて見つかる
        </li>
      </ol>
    </section>
  );
}
