import { useState } from "react";
import { type Example, examples } from "./examples";
import { KEY_STEP, MAX_KEY, MAX_VALUE, type Name, NAMES } from "./scale";
import { type Server, startServer, STATEMENTS } from "./server";
import { STATEMENT_TEXTS } from "./server-view";
import { nextText } from "./simulate/ddl";
import { READ_TEXTS } from "./simulate/read";
import { canRun, type Operation } from "./simulate/run";

type Props = {
  server: Server;
  onRun: (operation: Operation) => void;
  onReset: (server: Server) => void;
  onExample: (example: Example) => void;
};

const KEYS = Array.from({ length: MAX_KEY / KEY_STEP }, (_, at) => (at + 1) * KEY_STEP);

function TransactionRow({ by, server, onRun }: { by: Name } & Pick<Props, "server" | "onRun">) {
  const [key, setKey] = useState(by === "T1" ? 20 : 50);
  const [value, setValue] = useState(by === "T1" ? 28 : 18);
  const [newKey, setNewKey] = useState(by === "T1" ? 60 : 70);
  const button = (operation: Operation, text: string) => (
    <button type="button" disabled={!canRun(server, operation)} onClick={() => onRun(operation)}>
      {text}
    </button>
  );
  const keySelect = (name: string, chosen: number, onChoose: (key: number) => void) => (
    <label>
      {name}
      <select value={chosen} onChange={({ target }) => onChoose(Number(target.value))}>
        {KEYS.map((one) => (
          <option key={one}>{one}</option>
        ))}
      </select>
    </label>
  );
  const typed = (text: string) => setValue(Math.min(MAX_VALUE, Math.max(1, Math.trunc(Number(text)) || 1)));
  return (
    <div className="operate-row">
      <strong>{by}</strong>
      {keySelect("id", key, setKey)}
      <label>
        c
        <input type="number" min={1} max={MAX_VALUE} value={value} onChange={({ target }) => typed(target.value)} />
      </label>
      {button({ by, kind: "insert", key, value }, "挿入する")}
      {button({ by, kind: "update", key, value }, "c を更新する")}
      {button({ by, kind: "delete", key }, "削除する")}
      <span className="operate-divider" />
      {keySelect("新しい id", newKey, setNewKey)}
      {button({ by, kind: "update id", key, newKey }, "id を更新する")}
      <span className="operate-divider" />
      {button({ by, kind: "commit" }, "コミットする")}
      {button({ by, kind: "roll back" }, "ロールバックする")}
    </div>
  );
}

export function Controls({ server, onRun, onReset, onExample }: Props) {
  const isOver = server.next === "committed" || server.next === "rolled back";
  const isWaiting = !isOver && !canRun(server, { kind: "advance" });
  return (
    <div className="operate-controls">
      <div className="operate-row">
        <strong>DDL</strong>
        <label>
          ALTER TABLE t
          <select
            value={server.statement}
            disabled={server.next !== "prepare"}
            onChange={({ target }) => {
              const statement = STATEMENTS.find((one) => one === target.value);
              if (statement !== undefined) onReset({ ...server, statement });
            }}
          >
            {STATEMENTS.map((one) => (
              <option key={one} value={one}>
                {STATEMENT_TEXTS[one]}
              </option>
            ))}
          </select>
        </label>
        <button
          type="button"
          disabled={!canRun(server, { kind: "advance" })}
          onClick={() => onRun({ kind: "advance" })}
        >
          {nextText(server)}
        </button>
        {isWaiting && <span>T1 と T2 が終わると進める</span>}
        {server.next !== "prepare" && <span>ステートメントは、最初の状態に戻すと選べる</span>}
      </div>
      {NAMES.map((by) => (
        <TransactionRow key={by} by={by} server={server} onRun={onRun} />
      ))}
      <div className="operate-row">
        <strong>R</strong>
        {(["open view", "read table", "end reader"] as const).map((kind) => (
          <button key={kind} type="button" disabled={!canRun(server, { kind })} onClick={() => onRun({ kind })}>
            {READ_TEXTS[kind].replace(/^R [がを]/, "")}
          </button>
        ))}
        {!isOver && <span>テーブル t は、DDL が終わると読める</span>}
      </div>
      <div className="operate-row is-quiet">
        例で見る:
        {examples.map((example) => (
          <button key={example.title} type="button" onClick={() => onExample(example)}>
            {example.title}
          </button>
        ))}
      </div>
      <div className="operate-row is-quiet">
        <button type="button" onClick={() => onReset(startServer(server.statement))}>
          最初の状態に戻す
        </button>
      </div>
    </div>
  );
}
