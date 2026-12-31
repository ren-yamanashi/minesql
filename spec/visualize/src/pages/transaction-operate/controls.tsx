import { type ReactNode, useState } from "react";
import { type Example, examples } from "./examples";
import { type Name, NAMES, OWN_ROWS, SHARED } from "./scale";
import { type Begin, BEGINS, type Mode, type Server, startServer } from "./server";
import { canRun, type Operation } from "./simulate/run";

type Props = {
  server: Server;
  onRun: (operation: Operation) => void;
  onReset: (server: Server) => void;
  onExample: (example: Example) => void;
};

const BEGIN_KINDS: readonly Begin[] = ["begin", "begin-with-snapshot"];

const READS: { mode?: Mode; text: string }[] = [
  { text: "ロックなしで読む" },
  { mode: "S", text: "FOR SHARE で読む" },
  { mode: "X", text: "FOR UPDATE で読む" },
];

function OperationRows({ server, onRun }: Pick<Props, "server" | "onRun">) {
  const [by, setBy] = useState<Name>("T1");
  const [isOwn, setIsOwn] = useState(false);
  const row = isOwn ? OWN_ROWS[by] : SHARED;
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
          <select value={by} onChange={({ target }) => setBy(NAMES.find((name) => name === target.value) ?? by)}>
            {NAMES.map((name) => (
              <option key={name}>{name}</option>
            ))}
          </select>
        </label>
        {BEGIN_KINDS.map((kind) => (
          <span key={kind}>{button({ by, kind }, BEGINS[kind])}</span>
        ))}
        <span className="operate-divider" />
        {button({ by, kind: "commit" }, "コミットを 1 ステップ進める")}
        {button({ by, kind: "rollback" }, "全体のロールバックを 1 ステップ進める")}
      </div>
      <div className="operate-row">
        <label>
          行
          <select value={isOwn ? "own" : "shared"} onChange={({ target }) => setIsOwn(target.value === "own")}>
            <option value="shared">行 {SHARED} (どのトランザクションも使う)</option>
            <option value="own">
              行 {OWN_ROWS[by]} ({by} だけが使う)
            </option>
          </select>
        </label>
        {READS.map(({ mode, text }) => (
          <span key={text}>{button({ by, kind: "statement", statement: { kind: "read", row, mode } }, text)}</span>
        ))}
        {button({ by, kind: "statement", statement: { kind: "update", row } }, "更新する")}
        <span className="operate-divider" />
        {button({ by, kind: "statement", statement: { kind: "insert", row: server.nextRow } }, "新しい行を挿入する")}
      </div>
      <div className="operate-row">
        {button({ by, kind: "continue" }, "待ちの終わったステートメントの続きを進める")}
        {button({ by, kind: "end-statement" }, "ステートメントを終える")}
        {button({ by, kind: "undo-statement" }, "今のステートメントだけを戻す")}
        <span className="operate-divider" />
        {button({ by, kind: "timeout" }, "ロック待ちをタイムアウトさせる")}
        {button({ by, kind: "disconnect" }, "接続を切る")}
        <span className="operate-divider" />
        {button({ kind: "restart" }, "クラッシュして起動する")}
      </div>
    </>
  );
}

export function Controls({ server, onRun, onReset, onExample }: Props) {
  return (
    <div className="operate-controls">
      <OperationRows server={server} onRun={onRun} />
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
