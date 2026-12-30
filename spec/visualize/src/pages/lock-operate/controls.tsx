import { type ReactNode, useState } from "react";
import { type Example, examples } from "./examples";
import { MAX_KEY, type Name, NAMES } from "./scale";
import { LEVELS, type Mode, type Server, startServer } from "./server";
import { canRun, type Operation } from "./simulate/run";

type Props = {
  server: Server;
  onRun: (operation: Operation) => void;
  onReset: (server: Server) => void;
  onExample: (example: Example) => void;
};

function KeyInput({ label, value, onChange }: { label: string; value: number; onChange: (value: number) => void }) {
  return (
    <label>
      {label}
      <input
        type="number"
        min={1}
        max={MAX_KEY}
        value={value}
        onChange={({ target }) => onChange(Math.min(Math.max(Math.trunc(target.valueAsNumber) || 1, 1), MAX_KEY))}
      />
    </label>
  );
}

function Choice<T extends string>({ label, value, values, onChange }: ChoiceProps<T>) {
  return (
    <label>
      {label}
      <select value={value} onChange={({ target }) => onChange(values.find((one) => one === target.value) ?? value)}>
        {values.map((one) => (
          <option key={one}>{one}</option>
        ))}
      </select>
    </label>
  );
}
type ChoiceProps<T> = { label: string; value: T; values: readonly T[]; onChange: (value: T) => void };

const READS = ["FOR SHARE", "FOR UPDATE"] as const;
const MODES: Record<(typeof READS)[number], Mode> = { "FOR SHARE": "S", "FOR UPDATE": "X" };

function OperationRows({ server, onRun }: Pick<Props, "server" | "onRun">) {
  const [by, setBy] = useState<Name>("T1");
  const [level, setLevel] = useState<(typeof LEVELS)[number]>("REPEATABLE READ");
  const [read, setRead] = useState<(typeof READS)[number]>("FOR UPDATE");
  const [from, setFrom] = useState(15);
  const [to, setTo] = useState(25);
  const [key, setKey] = useState(20);
  const button = (operation: Operation, text: ReactNode) => (
    <button type="button" disabled={!canRun(server, operation)} onClick={() => onRun(operation)}>
      {text}
    </button>
  );
  return (
    <>
      <div className="operate-row">
        <Choice label="操作するトランザクション" value={by} values={NAMES} onChange={setBy} />
        <Choice label="分離レベル" value={level} values={LEVELS} onChange={setLevel} />
        {button({ by, kind: "begin", level }, "始める")}
        <span className="operate-divider" />
        {button({ by, kind: "continue" }, "続きを進める")}
        <span className="operate-divider" />
        {button({ by, kind: "rollback" }, "トランザクション全体を戻す")}
        {button({ by, kind: "commit" }, "コミットする")}
      </div>
      <div className="operate-row">
        <KeyInput label="キーの範囲" value={from} onChange={setFrom} />
        <KeyInput label="から" value={to} onChange={setTo} />
        まで
        <Choice label="読み方" value={read} values={READS} onChange={setRead} />
        {button({ by, kind: "statement", statement: { kind: "read", mode: MODES[read], from, to } }, "範囲を読む")}
      </div>
      <div className="operate-row">
        <KeyInput label="キー" value={key} onChange={setKey} />
        {button(
          { by, kind: "statement", statement: { kind: "read", mode: MODES[read], from: key, to: key } },
          `1 件を ${read} で読む`,
        )}
        {button({ by, kind: "statement", statement: { kind: "update", key } }, "更新する")}
        {button({ by, kind: "statement", statement: { kind: "delete", key } }, "削除する")}
        {button({ by, kind: "statement", statement: { kind: "insert", key } }, "挿入する")}
        <span className="operate-divider" />
        {button({ kind: "purge", key }, "パージで消す")}
      </div>
      <div className="operate-row">
        {button({ kind: "round" }, "バックグラウンドスレッドを 1 周させる")}
        {button({ kind: "advance" }, "待ちの上限まで時刻を進める")}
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
