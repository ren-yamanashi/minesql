import { useState } from "react";
import { type Example, examples, GROUPS } from "./examples";
import { MAX_NUMBER, MAX_ROWS, PARENTS, TEXTS } from "./scale";
import {
  type Column,
  currentColumns,
  emptyServer,
  idColumn,
  idOf,
  type Server,
  startServer,
  type Table,
  type Value,
  valueOf,
} from "./server";
import { canRun, type Operation } from "./simulate/run";
import { ALGORITHMS, type Algorithm, type Change, changesFor, changeText } from "./statement";

type Props = {
  server: Server;
  onRun: (operation: Operation) => void;
  onReset: (server: Server) => void;
  onExample: (example: Example) => void;
};
type RowProps = Pick<Props, "server" | "onRun">;

const NONE = "なし";

type SelectProps = { label: string; options: readonly string[]; value: string; onChange: (value: string) => void };

function Select({ label, options, value, onChange }: SelectProps) {
  return (
    <label>
      {label}
      <select value={value} onChange={({ target }) => onChange(target.value)}>
        {options.map((option) => (
          <option key={option}>{option}</option>
        ))}
      </select>
    </label>
  );
}

function RunButton({ operation, text, server, onRun }: RowProps & { operation: Operation; text: string }) {
  return (
    <button type="button" disabled={!canRun(server, operation)} onClick={() => onRun(operation)}>
      {text}
    </button>
  );
}

/** The change that the reader chose, or none where the table no longer offers it. */
const chosen = (changes: readonly Change[], text: string): Change | undefined =>
  changes.find((change) => changeText(change) === text);

function AlterRow({ server, onRun }: RowProps) {
  const [firstText, setFirst] = useState("");
  const [secondText, setSecond] = useState(NONE);
  const [algorithm, setAlgorithm] = useState<Algorithm>();
  const firsts = changesFor(server.table);
  const first = chosen(firsts, firstText) ?? firsts[0];
  const seconds = changesFor(server.table, [first]);
  const second = chosen(seconds, secondText);
  const changes = second === undefined ? [first] : [first, second];
  return (
    <div className="operate-row">
      <strong>ALTER TABLE t</strong>
      <Select label="変更 1" options={firsts.map(changeText)} value={changeText(first)} onChange={setFirst} />
      <Select
        label="変更 2"
        options={[NONE, ...seconds.map(changeText)]}
        value={second === undefined ? NONE : changeText(second)}
        onChange={setSecond}
      />
      <Select
        label="ALGORITHM"
        options={["指定なし", ...ALGORITHMS]}
        value={algorithm ?? "指定なし"}
        onChange={(text) => setAlgorithm(ALGORITHMS.find((one) => one === text))}
      />
      <RunButton operation={{ kind: "alter", changes, algorithm }} text="変更する" server={server} onRun={onRun} />
    </div>
  );
}

const optionsOf = (table: Table, { name, type }: Column): readonly Value[] => {
  if (type.kind === "VARCHAR") return TEXTS;
  if (table.foreignKeys.some(({ column }) => column === name)) return PARENTS;
  return Array.from({ length: MAX_NUMBER + 1 }, (_, value) => value);
};

type ValueProps = { table: Table; column: Column; value: Value; onChange: (value: Value) => void };

function ValueSelect({ table, column, value, onChange }: ValueProps) {
  const options = optionsOf(table, column);
  return (
    <Select
      label={column.name}
      options={options.map(String)}
      value={String(value)}
      onChange={(text) => onChange(options.find((one) => String(one) === text) ?? value)}
    />
  );
}

/** Keeps what the reader chose by the name of the column, as long as the column can still hold it. */
function valueIn(table: Table, column: Column, typed: Record<string, Value>, now?: Value): Value {
  const options = optionsOf(table, column);
  if (options.includes(typed[column.name])) return typed[column.name];
  // An update to the value that the row has does nothing
  if (now !== undefined) return options.find((one) => one !== now) ?? now;
  if (column.name !== table.primaryKey.at(-1)) return options[column.type.kind === "INT" && options.length > 3 ? 1 : 0];
  const ids = table.rows.map((row) => idOf(table, row));
  return options.find((id) => Number(id) > 0 && Number(id) % 10 === 0 && !ids.includes(Number(id))) ?? 1;
}

function InsertRow({ server, onRun }: RowProps) {
  const { table } = server;
  const [typed, setTyped] = useState<Record<string, Value>>({});
  const columns = currentColumns(table);
  const values = columns.map((column) => valueIn(table, column, typed));
  return (
    <div className="operate-row">
      <strong>INSERT</strong>
      {columns.map((column, at) => (
        <ValueSelect
          key={column.name}
          table={table}
          column={column}
          value={values[at]}
          onChange={(value) => setTyped({ ...typed, [column.name]: value })}
        />
      ))}
      <RunButton operation={{ kind: "insert", values }} text="挿入する" server={server} onRun={onRun} />
      {table.rows.length >= MAX_ROWS && <span>行は {MAX_ROWS} 件まで</span>}
    </div>
  );
}

function UpdateRow({ server, onRun }: RowProps) {
  const { table } = server;
  const [idText, setId] = useState("");
  const [name, setName] = useState("");
  const [typed, setTyped] = useState<Record<string, Value>>({});
  const ids = table.rows.map((row) => idOf(table, row));
  const columns = currentColumns(table).filter((column) => !table.primaryKey.includes(column.name));
  const id = ids.find((one) => String(one) === idText) ?? ids[0];
  const column = columns.find((one) => one.name === name) ?? columns[0];
  if (id === undefined || column === undefined) return null;
  const row = table.rows[ids.indexOf(id)];
  const value = valueIn(table, column, typed, valueOf(row, column).value);
  return (
    <div className="operate-row">
      <strong>UPDATE</strong>
      <Select label={idColumn(table).name} options={ids.map(String)} value={String(id)} onChange={setId} />
      <Select label="カラム" options={columns.map((one) => one.name)} value={column.name} onChange={setName} />
      <ValueSelect
        table={table}
        column={column}
        value={value}
        onChange={(next) => setTyped({ ...typed, [column.name]: next })}
      />
      <RunButton
        operation={{ kind: "update", id, column: column.name, value }}
        text="更新する"
        server={server}
        onRun={onRun}
      />
    </div>
  );
}

export function Controls({ server, onRun, onReset, onExample }: Props) {
  return (
    <div className="operate-controls">
      <AlterRow server={server} onRun={onRun} />
      <InsertRow server={server} onRun={onRun} />
      <UpdateRow server={server} onRun={onRun} />
      <div className="operate-row">
        <strong>SELECT</strong>
        <RunButton operation={{ kind: "read" }} text="すべての行を読む" server={server} onRun={onRun} />
      </div>
      {GROUPS.map((group) => (
        <div key={group} className="operate-row is-quiet">
          例で見る ({group}):
          {examples
            .filter((example) => example.group === group)
            .map((example) => (
              <button key={example.title} type="button" onClick={() => onExample(example)}>
                {example.title}
              </button>
            ))}
        </div>
      ))}
      <div className="operate-row is-quiet">
        <button type="button" onClick={() => onReset(startServer())}>
          最初の状態に戻す
        </button>
        <button type="button" onClick={() => onReset(emptyServer())}>
          空のテーブルから始める
        </button>
      </div>
    </div>
  );
}
