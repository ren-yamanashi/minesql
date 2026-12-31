import { useState } from "react";
import { firstServer, type Server, TABLES, type TableName } from "./disk";
import { type Example, examples } from "./examples";
import { gapText } from "./simulate/extend";
import { canRun, type Operation } from "./simulate/run";

type Props = {
  server: Server;
  onRun: (operation: Operation) => void;
  onReset: (server: Server) => void;
  onExample: (example: Example) => void;
};
type RowProps = Pick<Props, "server" | "onRun">;

function Table({ label, value, onChoose }: { label: string; value: TableName; onChoose: (table: TableName) => void }) {
  return (
    <label>
      {label}
      <select
        value={value}
        onChange={({ target }) => onChoose(TABLES.find((table) => table === target.value) ?? value)}
      >
        {TABLES.map((table) => (
          <option key={table} value={table}>
            {table}
          </option>
        ))}
      </select>
    </label>
  );
}

function Run({ server, onRun, operation, children }: RowProps & { operation: Operation; children: string }) {
  return (
    <button type="button" disabled={!canRun(server, operation)} onClick={() => onRun(operation)}>
      {children}
    </button>
  );
}

function TableRow({ server, onRun }: RowProps) {
  const [table, setTable] = useState<TableName>("b");
  const [indexes, setIndexes] = useState(1);
  return (
    <div className="operate-row">
      <Table label="テーブル" value={table} onChoose={setTable} />
      <label>
        インデックスの数
        <select value={indexes} onChange={({ target }) => setIndexes(Number(target.value))}>
          <option value={1}>1 (クラスタ化インデックスだけ)</option>
          <option value={2}>2 (セカンダリインデックスが 1 つ)</option>
        </select>
      </label>
      <Run server={server} onRun={onRun} operation={{ kind: "create", table, indexes }}>
        テーブルを作る
      </Run>
      <Run server={server} onRun={onRun} operation={{ kind: "drop", table }}>
        テーブルを消す
      </Run>
    </div>
  );
}

function FileRow({ server, onRun }: RowProps) {
  const [from, setFrom] = useState<TableName>("a");
  const [to, setTo] = useState<TableName>("b");
  const placed = server.disk.files.filter(({ isPlaced }) => isPlaced);
  return (
    <div className="operate-row">
      <Table label="コピー元のテーブル" value={from} onChoose={setFrom} />
      <Table label="置く先のテーブル名" value={to} onChoose={setTo} />
      <Run server={server} onRun={onRun} operation={{ kind: "place", from, to }}>
        ファイルのコピーを置く
      </Run>
      {placed.map(({ path }) => (
        <Run key={path} server={server} onRun={onRun} operation={{ kind: "remove", path }}>
          {`置いたファイル ${path} を消す`}
        </Run>
      ))}
    </div>
  );
}

function ServerRow({ server, onRun }: RowProps) {
  return (
    <div className="operate-row">
      <Run server={server} onRun={onRun} operation={{ kind: "stop" }}>
        サーバーを止める
      </Run>
      <Run server={server} onRun={onRun} operation={{ kind: "start" }}>
        サーバーを起動する
      </Run>
      <Run server={server} onRun={onRun} operation={{ kind: "extend-system" }}>
        システムテーブルスペースを伸ばす
      </Run>
      <Run server={server} onRun={onRun} operation={{ kind: "extend-undo", gap: "slow" }}>
        {server.memory?.hasExtendedUndo === true
          ? `undo テーブルスペースを伸ばす (前の伸長から ${gapText.slow}後)`
          : "undo テーブルスペースを伸ばす (起動してから初めて)"}
      </Run>
      <Run server={server} onRun={onRun} operation={{ kind: "extend-undo", gap: "quick" }}>
        {`undo テーブルスペースを伸ばす (前の伸長から ${gapText.quick}後)`}
      </Run>
    </div>
  );
}

export function Controls({ server, onRun, onReset, onExample }: Props) {
  return (
    <div className="operate-controls">
      <TableRow server={server} onRun={onRun} />
      <FileRow server={server} onRun={onRun} />
      <ServerRow server={server} onRun={onRun} />
      <div className="operate-row is-quiet">
        例で見る:
        {examples.map((example) => (
          <button key={example.title} type="button" onClick={() => onExample(example)}>
            {example.title}
          </button>
        ))}
        <button type="button" onClick={() => onReset(firstServer())}>
          最初の状態に戻す
        </button>
      </div>
    </div>
  );
}
