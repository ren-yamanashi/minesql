import type { ReactNode } from "react";
import { classOf } from "../boundary-operate/row-view";
import { Cell } from "./cell";
import type { OpenedTable } from "./server";
import type { Focus, Frame } from "./simulate/trace";
import "../boundary-operate/engine-view.css";

function Opened({ frame: { focus }, opened }: { frame: Frame; opened: OpenedTable }) {
  const line = (id: Focus, name: string, content: ReactNode, isNone = false) => (
    <div className={classOf("boundary-line", focus.includes(id) && "is-focused")}>
      <dt>{name}</dt>
      <dd className={classOf(isNone && "is-none")}>{content}</dd>
    </div>
  );
  const { cursor, isOver, rangeEnd, reservedWith } = opened;
  const noCursor = isOver ? "覚えていない" : "まだ決まっていない";
  return (
    <dl>
      {line("format", "内部形式", "t の定義から組み立てたもの")}
      {line(
        "cursor",
        "カーソルの位置",
        cursor === undefined ? noCursor : `id = ${cursor} のレコード`,
        cursor === undefined,
      )}
      {line(
        "rangeEnd",
        "範囲の終わり",
        rangeEnd === undefined ? "渡されていない" : `id = ${rangeEnd} (キーを含む)`,
        rangeEnd === undefined,
      )}
      {line(
        "reservedWith",
        "AUTO_INCREMENT の開始値と増分",
        reservedWith === undefined
          ? "まだ予約していない"
          : `開始値 ${reservedWith.offset}、増分 ${reservedWith.increment} (最後に予約したときの値)`,
        reservedWith === undefined,
      )}
    </dl>
  );
}

function Parts({ frame: { server, focus } }: { frame: Frame }) {
  const { state, locks } = server.transaction;
  return (
    <div className="write-parts">
      <div className={classOf("boundary-box boundary-transaction", focus.includes("transaction") && "is-focused")}>
        <h4>トランザクション</h4>
        <p>
          状態: <strong>{state}</strong>
        </p>
        <p>
          行ロック: <strong>{locks.length === 0 ? "無い" : `${locks.length} 件のレコード`}</strong>
        </p>
      </div>
      <div className={classOf("boundary-box boundary-transaction", focus.includes("counter") && "is-focused")}>
        <h4>t の AUTO_INCREMENT のカウンタ</h4>
        <p>
          次に振る値: <strong>{server.counter}</strong>
        </p>
      </div>
    </div>
  );
}

function changeText({ server, read = [], written = [], request }: Frame): string {
  const gone = written.filter((id) => !server.records.some((record) => record.id === id));
  if (gone.length > 0) return `この時点で、id = ${gone.join("、")} のレコードが無くなった`;
  const change = request?.name === "行を挿入する" ? "挿入された" : "変わった";
  if (written.length > 0) return `この時点で、id = ${written.join("、")} のレコードが${change}`;
  if (read.length > 0) return `この時点で、B+Tree のレコードを ${read.length} 件読んだ`;
  return request?.by === "executor" ? "この時点では、B+Tree を読み書きしていない" : "";
}

function Records({ frame }: { frame: Frame }) {
  const { server, read = [], written = [] } = frame;
  const cursor = server.opened?.cursor;
  return (
    <div className="boundary-hidden">
      <p className="boundary-hidden-name">ここから下は、サーバーから見えない部品</p>
      <h4>
        B+Tree: クラスタ化インデックスのレコード <small>大きい数字が id、小さい数字が a</small>
      </h4>
      <ol className="boundary-records write-records">
        {server.records.map((record) => (
          <Cell
            key={record.id}
            row={record}
            className={classOf(
              read.includes(record.id) && "is-read",
              written.includes(record.id) && "is-written",
              record.isDeleted && "is-deleted",
              server.transaction.locks.includes(record.id) && "is-locked",
              cursor === record.id && "is-cursor",
            )}
          >
            {record.isDeleted && <span className="write-mark">削除マーク</span>}
            {cursor === record.id && <span className="boundary-cursor">カーソル</span>}
          </Cell>
        ))}
      </ol>
      <p className="boundary-read-text">{changeText(frame)}</p>
    </div>
  );
}

export function EngineView({ frame }: { frame: Frame }) {
  const { server, focus } = frame;
  return (
    <section className="boundary-side is-engine">
      <h3>ストレージエンジン</h3>
      <div className={classOf("boundary-box boundary-opened write-opened", focus.includes("opened") && "is-focused")}>
        <h4>t の開いたテーブル</h4>
        {server.opened === undefined ? (
          <p className="is-none">無い</p>
        ) : (
          <Opened frame={frame} opened={server.opened} />
        )}
      </div>
      <Parts frame={frame} />
      <Records frame={frame} />
    </section>
  );
}
