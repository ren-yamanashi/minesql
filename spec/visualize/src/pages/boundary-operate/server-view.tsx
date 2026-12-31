import { BorderView } from "./border-view";
import { EngineView } from "./engine-view";
import { type Conditions, isPast, type Table } from "./server";
import { classOf, Row } from "./row-view";
import { endText, recordText } from "./simulate/read-text";
import type { Asker, Compared, Frame } from "./simulate/trace";
import "./server-view.css";

type Props = { frame: Frame; conditions: Conditions; table: Table };

const ASKERS: [Asker, string][] = [
  ["prepare", "プリペア"],
  ["session", "内部セッション"],
  ["executor", "エグゼキュータ"],
];

function tableCacheText({ opened, isInUse }: Frame["server"]): string {
  if (opened === undefined) return "t の開いたテーブルは無い";
  return isInUse ? "t の開いたテーブル: 使用中" : "t の開いたテーブル: 未使用";
}

function Comparison({ compared, conditions, table }: Pick<Props, "conditions" | "table"> & { compared: Compared }) {
  return (
    <p className={classOf("boundary-compared", compared.isOutside && "is-outside")}>
      サーバーが範囲の終わりと比べた: {recordText(table.records[compared.row])} の行は、{endText(conditions)} を
      {compared.isOutside ? "越えている" : "越えていない"}
    </p>
  );
}

function ServerSide({ frame: { server, request, focus, compared }, conditions, table }: Props) {
  return (
    <section className="boundary-side">
      <h3>サーバー</h3>
      <ul className="boundary-askers">
        {ASKERS.map(([id, name]) => (
          <li key={id} className={classOf(request?.by === id && "is-asker")}>
            {name}
          </li>
        ))}
      </ul>
      <div className={classOf("boundary-box", focus.includes("tableCache") && "is-focused")}>
        <h4>テーブルキャッシュ</h4>
        <p>{tableCacheText(server)}</p>
      </div>
      <div className={classOf("boundary-box boundary-received", focus.includes("received") && "is-focused")}>
        <h4>受け取った行</h4>
        <ol className="boundary-rows">
          {server.received.map((at) => (
            <Row
              key={at}
              record={table.records[at]}
              isBeyond={isPast(conditions, table.records[at])}
              className={classOf(server.outside === at && "is-outside")}
            />
          ))}
        </ol>
        {server.received.length === 0 && <p className="is-none">まだ無い</p>}
      </div>
      {compared !== undefined && <Comparison compared={compared} conditions={conditions} table={table} />}
    </section>
  );
}

/** The server and the storage engine on the two sides of the border, with what crosses it in the step. */
export function ServerView(props: Props) {
  const { request, path } = props.frame;
  return (
    <div className="boundary-server">
      <ServerSide {...props} />
      <BorderView request={request} isInside={path.some(({ step }) => step === "commit")} />
      <EngineView {...props} />
    </div>
  );
}
