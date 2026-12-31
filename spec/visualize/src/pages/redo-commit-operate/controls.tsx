import { type Example, examples } from "./examples";
import { type Log, startLog, transactionOf } from "./log";
import { type Load, LOADS, loadTitle, type TransactionId, TRANSACTIONS } from "./scale";
import { canRun, type Operation } from "./simulate/run";

type Props = {
  log: Log;
  chosen: TransactionId;
  onChoose: (id: TransactionId) => void;
  /** What the other threads have measured when the chosen transaction commits. */
  load: Load;
  onLoad: (load: Load) => void;
  onRun: (operation: Operation) => void;
  onReset: (log: Log) => void;
  onExample: (example: Example) => void;
};

export function Controls({ log, chosen, onChoose, load, onLoad, onRun, onReset, onExample }: Props) {
  const isStopped = transactionOf(log, chosen).state === "copying";
  const button = (label: string, operation: Operation) => (
    <button type="button" disabled={!canRun(log, operation)} onClick={() => onRun(operation)}>
      {label}
    </button>
  );
  return (
    <div className="operate-controls">
      <div className="operate-row">
        <label>
          トランザクション
          <select value={chosen} onChange={(event) => onChoose(Number(event.target.value) as TransactionId)}>
            {TRANSACTIONS.map((id) => (
              <option key={id} value={id}>
                {id}
              </option>
            ))}
          </select>
        </label>
        {button("ページを変更する", { kind: "change", by: chosen })}
        {isStopped
          ? button("続きをコピーする", { kind: "copy", by: chosen })
          : button("変更して、コピーする前で止める", { kind: "reserve", by: chosen })}
        {button("コミットする", { kind: "commit", by: chosen, load })}
        <label>
          コミットのときに測ってある値
          <select value={LOADS.indexOf(load)} onChange={(event) => onLoad(LOADS[Number(event.target.value)])}>
            {LOADS.map((one, at) => (
              <option key={loadTitle(one)} value={at}>
                {loadTitle(one)}
              </option>
            ))}
          </select>
        </label>
        <span className="operate-divider" />
        {button("書き込みを進める", { kind: "write" })}
        {button("同期を進める", { kind: "flush" })}
        <span className="operate-divider" />
        {button("クラッシュ (サーバーだけ)", { kind: "crash", what: "server" })}
        {button("クラッシュ (OS ごと)", { kind: "crash", what: "os" })}
      </div>
      <div className="operate-row is-quiet">
        例で見る:
        {examples.map((example) => (
          <button key={example.title} type="button" onClick={() => onExample(example)}>
            {example.title}
          </button>
        ))}
        <button type="button" onClick={() => onReset(startLog())}>
          最初の状態に戻す
        </button>
      </div>
    </div>
  );
}
