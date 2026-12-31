import type { ReactNode } from "react";
import { BorderView } from "../boundary-operate/border-view";
import { classOf } from "../boundary-operate/row-view";
import type { Asker } from "../boundary-operate/simulate/trace";
import { Cell } from "./cell";
import { EngineView } from "./engine-view";
import type { Row, Server } from "./server";
import type { Focus, Frame } from "./simulate/trace";
import "../boundary-operate/server-view.css";
import "./write-view.css";

const ASKERS: [Asker, string][] = [
  ["prepare", "プリペア"],
  ["session", "内部セッション"],
  ["executor", "エグゼキュータ"],
];

function tableCacheText({ opened, isInUse }: Server): string {
  if (opened === undefined) return "t の開いたテーブルは無い";
  return isInUse ? "t の開いたテーブル: 使用中" : "t の開いたテーブル: 未使用";
}

function Reserved({ reserved: { values, used } }: Pick<Server, "reserved">) {
  if (values.length === 0) return <p className="is-none">まだ無い</p>;
  return (
    <ol className="boundary-rows">
      {values.map((value, at) => (
        <li key={value} className={classOf("boundary-row write-value", at < used && "is-used")}>
          <strong>{value}</strong>
        </li>
      ))}
    </ol>
  );
}

function RowBuffer({ rowBuffer }: Pick<Server, "rowBuffer">) {
  if (rowBuffer === undefined) return <p className="is-none">まだ無い</p>;
  const { row, before } = rowBuffer;
  return (
    <dl className="write-buffer">
      {before !== undefined && (
        <div>
          <dt>変更前の行</dt>
          <dd>
            <ol className="boundary-rows">
              <Cell row={before} />
            </ol>
          </dd>
        </div>
      )}
      <div>
        <dt>{before === undefined ? "行" : "変更後の行"}</dt>
        <dd>
          <ol className="boundary-rows">
            <Cell row={row} />
          </ol>
        </dd>
      </div>
    </dl>
  );
}

function ServerSide({ frame: { server, request, focus } }: { frame: Frame }) {
  const box = (id: Focus, title: ReactNode, content: ReactNode) => (
    <div className={classOf("boundary-box", focus.includes(id) && "is-focused")}>
      <h4>{title}</h4>
      {content}
    </div>
  );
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
      {box("tableCache", "テーブルキャッシュ", <p>{tableCacheText(server)}</p>)}
      {box(
        "session",
        "内部セッションが持つトランザクションの状態",
        <p>
          <strong>{server.isInBegin ? "進行中 (BEGIN の中)" : "BEGIN の外"}</strong>
        </p>,
      )}
      {box("reserved", "予約した AUTO_INCREMENT の値", <Reserved reserved={server.reserved} />)}
      {box("rowBuffer", "行バッファ", <RowBuffer rowBuffer={server.rowBuffer} />)}
    </section>
  );
}

/** The server and the storage engine on the two sides of the border, with what crosses it in the step. */
export function ServerView({ frame }: { frame: Frame }) {
  return (
    <div className="boundary-server write-server">
      <ServerSide frame={frame} />
      <BorderView request={frame.request} isInside={frame.isInside ?? false} />
      <EngineView frame={frame} />
    </div>
  );
}
