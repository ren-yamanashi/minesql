import { type ReactNode, useState } from "react";
import { type Example, examples } from "./examples";
import { type RowId, ROWS, type SessionId, SESSIONS } from "./scale";
import { LEVELS, type Server, startServer } from "./server";
import { canRun, type Operation } from "./simulate/run";

const MAX_VALUE = 999;

type Props = {
  server: Server;
  onRun: (operation: Operation) => void;
  onReset: (server: Server) => void;
  onExample: (example: Example) => void;
};

function SessionRows({ server, onRun }: Pick<Props, "server" | "onRun">) {
  const [by, setBy] = useState<SessionId>("T1");
  const [row, setRow] = useState<RowId>(10);
  const [value, setValue] = useState(110);
  const button = (operation: Operation, text: ReactNode) => (
    <button type="button" disabled={!canRun(server, operation)} onClick={() => onRun(operation)}>
      {text}
    </button>
  );
  return (
    <>
      <div className="operate-row">
        <label>
          操作するトランザクション
          <select
            value={by}
            onChange={({ target }) => setBy(SESSIONS.find((session) => session === target.value) ?? "T1")}
          >
            {SESSIONS.map((session) => (
              <option key={session}>{session}</option>
            ))}
          </select>
        </label>
        {LEVELS.map((level) => (
          <span key={level}>{button({ by, kind: "begin", level }, `${level} で始める`)}</span>
        ))}
        <span className="operate-divider" />
        {button({ by, kind: "commit" }, "コミットする")}
        {button({ by, kind: "rollback" }, "ロールバックする")}
      </div>
      <div className="operate-row">
        <label>
          行 (主キー)
          <select
            value={row}
            onChange={({ target }) => setRow(ROWS.find((one) => String(one) === target.value) ?? ROWS[0])}
          >
            {ROWS.map((one) => (
              <option key={one}>{one}</option>
            ))}
          </select>
        </label>
        {button({ by, kind: "read", row }, "読む")}
        <label>
          値
          <input
            type="number"
            min={0}
            max={MAX_VALUE}
            value={value}
            onChange={({ target }) => setValue(Math.min(Math.max(Math.trunc(target.valueAsNumber) || 0, 0), MAX_VALUE))}
          />
        </label>
        {button({ by, kind: "insert", row, value }, "挿入する")}
        {button({ by, kind: "update", row, value }, "更新する")}
        {button({ by, kind: "delete", row }, "削除する")}
        <span className="operate-divider" />
        {button({ kind: "purge" }, "パージを 1 回進める")}
      </div>
    </>
  );
}

export function Controls({ server, onRun, onReset, onExample }: Props) {
  return (
    <div className="operate-controls">
      <SessionRows server={server} onRun={onRun} />
      <div className="operate-row is-quiet">
        例で見る:
        {examples.map((example) => (
          <button key={example.title} type="button" onClick={() => onExample(example)}>
            {example.title}
          </button>
        ))}
        <button type="button" onClick={() => onReset(startServer())}>
          最初の状態に戻す
        </button>
      </div>
    </div>
  );
}
