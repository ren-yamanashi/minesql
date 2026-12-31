import { classOf, isAt } from "./class-of";
import type { Server, Usability } from "./server";
import type { Focus } from "./simulate/trace";

const CONDITIONS: [string, (one: Usability) => boolean][] = [
  ["セカンダリインデックスなら、作成の状態が完了", ({ isFinished }) => isFinished],
  ["破損の印が付いていない", ({ isIntact }) => isIntact],
  ["作ったトランザクションの ID が Read View から見える", ({ isVisible }) => isVisible],
  [
    "挿入を行ログに書いたトランザクションがあれば、その最大の ID (行ログの最大の ID) も Read View から見える",
    ({ isRowLogIdVisible }) => isRowLogIdVisible,
  ],
];

function Judged({ usability }: { usability: Usability }) {
  const { index, trxId, rowLogId } = usability;
  const isUsable = CONDITIONS.every(([, holds]) => holds(usability));
  return (
    <table>
      <thead>
        <tr>
          <th>
            {index}を使えるか (作ったトランザクションの ID {trxId}
            {rowLogId !== undefined && `、行ログの最大の ID ${rowLogId}`})
          </th>
          <th>成り立つか</th>
        </tr>
      </thead>
      <tbody>
        {CONDITIONS.map(([text, holds]) => (
          <tr key={text} className={classOf(!holds(usability) && "is-unmet")}>
            <td>{text}</td>
            <td>{holds(usability) ? "はい" : "いいえ"}</td>
          </tr>
        ))}
        <tr>
          <td>結果</td>
          <td>{isUsable ? "使える" : "使えない。テーブルの定義が変わったエラーを返す"}</td>
        </tr>
      </tbody>
    </table>
  );
}

/** The transaction that reads: its Read View, and whether the last read could use the index. */
export function ReaderView({ server: { reader }, focus }: { server: Server; focus: Focus }) {
  return (
    <section className={classOf("ddl-inplace-reader", isAt(focus, "reader") && "is-focused")}>
      <h3>
        読むトランザクション R <small>行を変えないので、トランザクション ID を持たない</small>
      </h3>
      {reader === undefined ? (
        <p className="is-none">Read View は無い</p>
      ) : (
        <>
          <ul className="ddl-inplace-chips">
            <li>見えない下限 {reader.view.lowLimit}</li>
            <li>必ず見える上限 {reader.view.upLimit}</li>
            <li>一覧 [{reader.view.open.join(", ")}]</li>
          </ul>
          {reader.usability && <Judged usability={reader.usability} />}
        </>
      )}
    </section>
  );
}
