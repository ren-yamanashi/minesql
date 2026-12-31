import type { ReactNode } from "react";
import { classOf, Row } from "./row-view";
import { CACHE_ROWS, type Conditions, endsOf, type IndexRecord, type OpenedTable, type Table } from "./server";
import { recordText } from "./simulate/read-text";
import type { Focus, Frame } from "./simulate/trace";
import "./engine-view.css";

type Props = { frame: Frame; conditions: Conditions; table: Table };

const isOutOf = (conditions: Conditions, { a }: IndexRecord): boolean => {
  const { low, high } = endsOf(conditions);
  return a < low || a > high;
};

function cursorText({ cursor, isOver }: OpenedTable, { records }: Table): string {
  if (cursor === undefined) return isOver ? "覚えていない" : "まだ決まっていない";
  const record = `${recordText(records[cursor.at])} のレコード`;
  return cursor.isReadAgain ? `${record}の手前 (次に読むときは、このレコードから)` : record;
}

type SlotsProps = { rows: readonly number[]; size: number; conditions: Conditions; table: Table };

function Slots({ rows, size, conditions, table }: SlotsProps) {
  return (
    <ol className="boundary-rows">
      {rows.map((at) => (
        <Row key={at} record={table.records[at]} isBeyond={isOutOf(conditions, table.records[at])} />
      ))}
      {Array.from({ length: size - rows.length }, (_, at) => (
        <li key={`free ${at}`} className="boundary-row is-free" aria-label="空き" />
      ))}
    </ol>
  );
}

function Opened({ frame: { focus }, opened, conditions, table }: Props & { opened: OpenedTable }) {
  const line = (id: Focus, name: string, content: ReactNode, isNone = false) => (
    <div className={classOf("boundary-line", focus.includes(id) && "is-focused")}>
      <dt>{name}</dt>
      <dd className={classOf(isNone && "is-none")}>{content}</dd>
    </div>
  );
  const { rowCache, buffer, hasCondition, cursor, rangeEnd } = opened;
  return (
    <dl>
      {line("format", "内部形式", "t の定義から組み立てたもの")}
      {line("cursor", "カーソルの位置", cursorText(opened, table), cursor === undefined)}
      {line(
        "rowCache",
        `${CACHE_ROWS} 行分のキャッシュ`,
        <Slots rows={rowCache} size={CACHE_ROWS} conditions={conditions} table={table} />,
      )}
      {line("condition", "インデックス条件", hasCondition ? "b % 2 = 0" : "渡されていない", !hasCondition)}
      {line(
        "rangeEnd",
        "範囲の終わり",
        rangeEnd === undefined ? "渡されていない" : `a = ${rangeEnd} (キーを含む)`,
        rangeEnd === undefined,
      )}
      {line(
        "buffer",
        "レコードバッファ",
        buffer === undefined ? (
          "渡されていない"
        ) : (
          <Slots rows={buffer} size={table.bufferRows} conditions={conditions} table={table} />
        ),
        buffer === undefined,
      )}
    </dl>
  );
}

function TransactionView({ frame: { server, focus } }: { frame: Frame }) {
  const { state, hasReadView, locks } = server.transaction;
  return (
    <div className={classOf("boundary-box boundary-transaction", focus.includes("transaction") && "is-focused")}>
      <h4>トランザクション</h4>
      <p>
        状態: <strong>{state}</strong>
      </p>
      <p>
        Read View: <strong>{hasReadView ? "ある" : "無い"}</strong>
      </p>
      <p>
        行ロック: <strong>{locks.length === 0 ? "無い" : `${locks.length} 件のレコード`}</strong>
      </p>
    </div>
  );
}

function readText({ read, request }: Frame): string {
  if (request?.by !== "executor" || read === undefined) return "";
  return read.length === 0
    ? "この時点では、B+Tree を読んでいない"
    : `この時点で、B+Tree のレコードを ${read.length} 件読んだ`;
}

function Records({ frame, conditions, table }: Props) {
  const { server, read = [] } = frame;
  const cursor = server.opened?.cursor;
  return (
    <div className="boundary-hidden">
      <p className="boundary-hidden-name">ここから下は、サーバーから見えない部品</p>
      <h4>
        B+Tree: インデックス (a, b) のレコード <small>大きい数字が a、小さい数字が b</small>
      </h4>
      <ol className="boundary-records">
        {table.records.map((record, at) => (
          <Row
            key={at}
            record={record}
            isBeyond={isOutOf(conditions, record)}
            className={classOf(
              read.includes(at) && "is-read",
              server.transaction.locks.includes(at) && "is-locked",
              cursor?.at === at && "is-cursor",
            )}
          >
            {cursor?.at === at && (
              <span className="boundary-cursor">
                {cursor.isReadAgain ? "カーソル (このレコードの手前)" : "カーソル"}
              </span>
            )}
          </Row>
        ))}
      </ol>
      <p className="boundary-read-text">{readText(frame)}</p>
    </div>
  );
}

export function EngineView(props: Props) {
  const { server, focus } = props.frame;
  return (
    <section className="boundary-side is-engine">
      <h3>ストレージエンジン</h3>
      <div className={classOf("boundary-box boundary-opened", focus.includes("opened") && "is-focused")}>
        <h4>
          t の開いたテーブル <small>サーバーは、返った行が溜めた行かを知らされない</small>
        </h4>
        {server.opened === undefined ? <p className="is-none">無い</p> : <Opened {...props} opened={server.opened} />}
      </div>
      <TransactionView frame={props.frame} />
      <Records {...props} />
    </section>
  );
}
