import { useState } from "react";
import { type Example, examples, startTree } from "./examples";
import { markedRecords } from "./simulate/delete";
import { emptyTree, type Operation } from "./simulate/run";
import type { Tree } from "./tree";

const LARGEST = 999;

const keyOf = (text: string): number | undefined => {
  const key = Number(text);
  return text !== "" && Number.isInteger(key) && key >= 1 && key <= LARGEST ? key : undefined;
};

type Props = {
  tree: Tree;
  keyInput: string;
  onKeyInput: (text: string) => void;
  onRun: (operation: Operation) => void;
  onReset: (tree: Tree) => void;
  onExample: (example: Example) => void;
};

export function Controls({ tree, keyInput, onKeyInput, onRun, onReset, onExample }: Props) {
  const [newKeyInput, setNewKeyInput] = useState("");
  const [opened, setOpened] = useState<"insert" | "update" | "scan" | "estimate">();
  const [upperInput, setUpperInput] = useState("");
  const [updateSize, setUpdateSize] = useState<number>();
  const key = keyOf(keyInput);
  const newKey = keyOf(newKeyInput);
  const upper = keyOf(upperInput);
  const marked = markedRecords(tree).length;
  const start = (operation: Operation) => {
    setOpened(undefined);
    onRun(operation);
  };
  const button = (
    label: string,
    kind: "search" | "insert" | "update" | "delete" | "scan",
    fields: { size?: number; isBackward?: boolean } = {},
  ) => (
    <button
      type="button"
      disabled={key === undefined}
      onClick={() => key !== undefined && start({ kind, key, ...fields })}
    >
      {label}
    </button>
  );
  const opener = (label: string, kind: "insert" | "update" | "scan" | "estimate") => (
    <button
      type="button"
      disabled={key === undefined}
      aria-expanded={opened === kind}
      onClick={() => setOpened(opened === kind ? undefined : kind)}
    >
      {label}
    </button>
  );
  return (
    <div className="operate-controls">
      <div className="operate-row">
        <label>
          キー
          <input
            type="number"
            min="1"
            max={LARGEST}
            value={keyInput}
            onChange={(event) => onKeyInput(event.target.value)}
          />
        </label>
      </div>
      <div className="operate-row">
        {button("検索", "search")}
        {opener("挿入", "insert")}
        {opener("更新", "update")}
        {button("削除", "delete")}
        {opener("ここから走査", "scan")}
        {opener("行数の見積もり", "estimate")}
        <span className="operate-divider" />
        <button type="button" disabled={marked === 0} onClick={() => start({ kind: "purge" })}>
          パージ (削除マーク {marked} 件)
        </button>
      </div>
      {opened === "insert" && (
        <div className="operate-row is-opened">
          <span>レコードの大きさ</span>
          {button("1 マスで挿入", "insert", { size: 1 })}
          {button("2 マスで挿入", "insert", { size: 2 })}
        </div>
      )}
      {opened === "estimate" && (
        <div className="operate-row is-opened">
          <span>{key} 以上</span>
          <label>
            <input
              type="number"
              min={key}
              max={LARGEST}
              aria-label="区間の上限"
              value={upperInput}
              onChange={(event) => setUpperInput(event.target.value)}
            />
            以下
          </label>
          <button
            type="button"
            disabled={key === undefined || upper === undefined || upper < key}
            onClick={() => key !== undefined && upper !== undefined && start({ kind: "estimate", key, to: upper })}
          >
            見積もる
          </button>
        </div>
      )}
      {opened === "scan" && (
        <div className="operate-row is-opened">
          <span>走査する向き</span>
          {button("大きい方へ", "scan")}
          {button("小さい方へ", "scan", { isBackward: true })}
        </div>
      )}
      {opened === "update" && (
        <div className="operate-row is-opened">
          <label>
            更新後の大きさ
            <select
              value={updateSize ?? ""}
              onChange={({ target }) => setUpdateSize(target.value === "" ? undefined : Number(target.value))}
            >
              <option value="">変えない</option>
              <option value="1">1 マス</option>
              <option value="2">2 マス</option>
            </select>
          </label>
          {button("値を更新", "update", { size: updateSize })}
          <span className="operate-divider" />
          <label>
            変更後のキー
            <input
              type="number"
              min="1"
              max={LARGEST}
              value={newKeyInput}
              onChange={(event) => setNewKeyInput(event.target.value)}
            />
          </label>
          <button
            type="button"
            disabled={key === undefined || newKey === undefined}
            onClick={() => key !== undefined && newKey !== undefined && start({ kind: "rekey", key, to: newKey })}
          >
            キーを変更
          </button>
        </div>
      )}
      <div className="operate-row is-quiet">
        <span>例で見る</span>
        {examples.map((example) => (
          <button
            key={example.title}
            type="button"
            onClick={() => {
              setOpened(undefined);
              onExample(example);
            }}
          >
            {example.title}
          </button>
        ))}
      </div>
      <div className="operate-row is-quiet">
        <span>ツリーを作り直す</span>
        <button type="button" onClick={() => onReset(startTree)}>
          最初のツリー
        </button>
        <button type="button" onClick={() => onReset(emptyTree)}>
          空のツリー
        </button>
      </div>
    </div>
  );
}
