import { type Example, examples, startingPool } from "./examples";
import { pageOf } from "./page-input";
import { type Pool, startPool } from "./pool";
import { PAGES } from "./scale";
import type { Operation } from "./simulate/run";

type Props = {
  pageInput: string;
  /** Whether a thread without a free block has woken the page cleaner. */
  isWoken: boolean;
  onPageInput: (text: string) => void;
  onRun: (operation: Operation) => void;
  onReset: (pool: Pool) => void;
  onExample: (example: Example) => void;
};

export function Controls({ pageInput, isWoken, onPageInput, onRun, onReset, onExample }: Props) {
  const page = pageOf(pageInput);
  return (
    <div className="operate-controls">
      <div className="operate-row">
        <label>
          ページ (1〜{PAGES})
          <input
            type="number"
            min="1"
            max={PAGES}
            value={pageInput}
            onChange={(event) => onPageInput(event.target.value)}
          />
        </label>
        <button type="button" disabled={page === undefined} onClick={() => page && onRun({ kind: "read", page })}>
          読む
        </button>
        <button type="button" disabled={page === undefined} onClick={() => page && onRun({ kind: "modify", page })}>
          変更する
        </button>
        <span className="operate-divider" />
        <button type="button" onClick={() => onRun({ kind: "clean" })}>
          ページクリーナーを 1 周させる
        </button>
        <button
          type="button"
          disabled={!isWoken}
          title={isWoken ? undefined : "空きブロックを待つスレッドがページクリーナーを起こした後に押せる"}
          onClick={() => onRun({ kind: "wake" })}
        >
          起こされたページクリーナーを 1 周させる
        </button>
        <button type="button" onClick={() => onRun({ kind: "wait" })}>
          1 秒待つ
        </button>
        <button type="button" onClick={() => onRun({ kind: "restart" })}>
          終了して起動する
        </button>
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
        バッファプールを作り直す:
        <button type="button" onClick={() => onReset(startPool())}>
          起動直後 (どのブロックも空)
        </button>
        <button type="button" onClick={() => onReset(startingPool)}>
          ページ 1〜4 を読み、ページ 3 を変更した後
        </button>
      </div>
    </div>
  );
}
