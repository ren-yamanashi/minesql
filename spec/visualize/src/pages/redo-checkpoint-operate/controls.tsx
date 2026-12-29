import { type Example, examples } from "./examples";
import { canRun, type Operation } from "./simulate/run";
import { type Space, startSpace } from "./space";

type Props = {
  space: Space;
  onRun: (operation: Operation) => void;
  onReset: (space: Space) => void;
  onExample: (example: Example) => void;
};

const BUTTONS: readonly [string, Operation][] = [
  ["変更を続ける", "change"],
  ["ページクリーナーの 1 周", "cleaner"],
  ["チェックポイントのスレッドの 1 周", "checkpointer"],
];

export function Controls({ space, onRun, onReset, onExample }: Props) {
  return (
    <div className="operate-controls">
      <div className="operate-row">
        {BUTTONS.map(([label, operation]) => (
          <button key={operation} type="button" disabled={!canRun(space, operation)} onClick={() => onRun(operation)}>
            {label}
          </button>
        ))}
      </div>
      <div className="operate-row is-quiet">
        例で見る:
        {examples.map((example) => (
          <button key={example.title} type="button" onClick={() => onExample(example)}>
            {example.title}
          </button>
        ))}
        <button type="button" onClick={() => onReset(startSpace())}>
          最初の状態に戻す
        </button>
      </div>
    </div>
  );
}
