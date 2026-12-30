import { useState } from "react";
import { type Example, examples } from "./examples";
import { type TransactionId, TRANSACTIONS } from "./scale";
import { dirtyPages, pageName, type PageId, type RowId, ROWS, type Server, type Setting, startServer } from "./server";
import { canRun, type Operation, ROLLBACK_NAME } from "./simulate/run";

type Props = {
  server: Server;
  onRun: (operation: Operation) => void;
  onReset: (server: Server) => void;
  onExample: (example: Example) => void;
};

type SelectProps<Value extends string | number> = {
  label: string;
  value: Value;
  options: readonly Value[];
  nameOf?: (value: Value) => string;
  onChoose: (value: Value) => void;
};

function Select<Value extends string | number>({ label, value, options, nameOf, onChoose }: SelectProps<Value>) {
  return (
    <label>
      {label}
      <select
        value={value}
        onChange={(event) => onChoose(options.find((one) => String(one) === event.target.value) ?? value)}
      >
        {options.map((one) => (
          <option key={one} value={one}>
            {nameOf?.(one) ?? one}
          </option>
        ))}
      </select>
    </label>
  );
}

const SETTINGS: readonly Setting[] = [0, 1, 2];

export function Controls({ server, onRun, onReset, onExample }: Props) {
  const [by, setBy] = useState<TransactionId>(1);
  const [row, setRow] = useState<RowId>("a");
  const [asked, setAsked] = useState<PageId>("page4");
  const [setting, setSetting] = useState<Setting>(1);
  const dirty = server.memory === undefined ? [] : dirtyPages(server.memory);
  // The page chosen before may be clean by now
  const page = dirty.includes(asked) ? asked : (dirty[0] ?? asked);
  const button = (label: string, operation: Operation) => (
    <button type="button" disabled={!canRun(server, operation)} onClick={() => onRun(operation)}>
      {label}
    </button>
  );
  return (
    <div className="operate-controls">
      <div className="operate-row">
        <Select label="トランザクション" value={by} options={TRANSACTIONS} onChoose={setBy} />
        <Select label="行" value={row} options={ROWS} onChoose={setRow} />
        {button("行を変更する", { kind: "change", by, row })}
        {button("コミットする", { kind: "commit", by })}
        <span className="operate-divider" />
        {button("redo ログを同期する", { kind: "sync", upTo: "all" })}
        {button("レコード 1 つ分だけ同期する", { kind: "sync", upTo: "one" })}
        <span className="operate-divider" />
        {button("チェックポイントを書く", { kind: "checkpoint" })}
      </div>
      <div className="operate-row">
        <Select
          label="ダーティーページ"
          value={page}
          options={dirty.length === 0 ? [page] : dirty}
          nameOf={dirty.length === 0 ? () => "無い" : pageName}
          onChoose={setAsked}
        />
        {button("書き出す", { kind: "write", page })}
        {button("書き出しの途中でクラッシュ", { kind: "crash-in-write", page })}
        <span className="operate-divider" />
        {button("クラッシュ", { kind: "crash" })}
        <Select label="設定" value={setting} options={SETTINGS} onChoose={setSetting} />
        {button("正常終了", { kind: "shutdown", setting })}
        <span className="operate-divider" />
        {button("起動する", { kind: "start" })}
        {button(ROLLBACK_NAME, { kind: "rollback" })}
      </div>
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
