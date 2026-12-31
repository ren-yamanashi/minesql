import { useState } from "react";
import { type Example, examples } from "./examples";
import { emptyServer, type Name, NAMES, type Server, startServer, type Statement, THREADS } from "./server";
import { canRun, type Operation } from "./simulate/run";
import { statementText } from "./simulate/statement";

type Props = {
  server: Server;
  onRun: (operation: Operation) => void;
  onReset: (server: Server) => void;
  onExample: (example: Example) => void;
};

function NameSelect({ label, value, onChange }: { label: string; value: Name; onChange: (name: Name) => void }) {
  return (
    <label>
      {label}
      <select value={value} onChange={({ target }) => onChange(NAMES.find((one) => one === target.value) ?? value)}>
        {NAMES.map((name) => (
          <option key={name}>{name}</option>
        ))}
      </select>
    </label>
  );
}

function ThreadSelect({ server, onRun }: Pick<Props, "server" | "onRun">) {
  const { thread, other } = server;
  return (
    <label>
      操作するスレッド
      <select
        value={thread}
        disabled={!canRun(server, { kind: "switch", thread: other.thread })}
        onChange={() => onRun({ kind: "switch", thread: other.thread })}
      >
        {THREADS.map((one) => (
          <option key={one}>{one}</option>
        ))}
      </select>
    </label>
  );
}

function OperationRows({ server, onRun }: Pick<Props, "server" | "onRun">) {
  const [name, setName] = useState<Name>("t");
  const [to, setTo] = useState<Name>("u");
  const statements: Statement[] = [
    { kind: "create", name },
    { kind: "create", name, isOverColumnLimit: true },
    { kind: "drop", name },
    { kind: "rename", name, to },
  ];
  const button = (operation: Operation, text: string) => (
    <button key={text} type="button" disabled={!canRun(server, operation)} onClick={() => onRun(operation)}>
      {text}
    </button>
  );
  return (
    <>
      <div className="operate-row">
        <ThreadSelect server={server} onRun={onRun} />
        <span className="operate-divider" />
        <NameSelect label="テーブル" value={name} onChange={setName} />
        <NameSelect label="変更後の名前" value={to} onChange={setTo} />
        {statements.map((statement) => button({ kind: "begin", statement }, statementText(statement)))}
      </div>
      <div className="operate-row">
        {button({ kind: "advance" }, "DDL を 1 ステップ進める")}
        {button({ kind: "advance to record" }, "DDL を進め、記録を消す前で止める")}
        {button({ kind: "commit" }, "コミットする")}
        {button({ kind: "roll back" }, "ロールバックする")}
        <span className="operate-divider" />
        {button({ kind: "replay" }, "記録を 1 件再生する")}
        <label>
          <input
            type="checkbox"
            checked={server.failsNextDelete}
            onChange={({ target }) => onRun({ kind: "fail next delete", isOn: target.checked })}
          />
          次のファイルの削除を失敗させる
        </label>
      </div>
      <div className="operate-row">
        {button({ kind: "crash" }, "クラッシュする")}
        {button({ kind: "replay and crash" }, "記録を 1 件再生し、消す前にクラッシュする")}
        {button({ kind: "start" }, "起動する")}
      </div>
    </>
  );
}

export function Controls({ server, onRun, onReset, onExample }: Props) {
  return (
    <div className="operate-controls ddl-log-controls">
      <OperationRows server={server} onRun={onRun} />
      <div className="operate-row is-quiet">
        例で見る:
        {examples.map((example) => (
          <button key={example.title} type="button" onClick={() => onExample(example)}>
            {example.title}
          </button>
        ))}
      </div>
      <div className="operate-row is-quiet">
        <button type="button" onClick={() => onReset(startServer())}>
          最初の状態に戻す
        </button>
        <button type="button" onClick={() => onReset(emptyServer())}>
          テーブルが無い状態にする
        </button>
      </div>
    </div>
  );
}
