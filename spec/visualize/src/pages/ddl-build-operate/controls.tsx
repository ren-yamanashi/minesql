import { type Example, examples } from "./examples";
import { FILLS, MAX_FILL, MEMORIES, memoryText, MIN_FILL, SIZES } from "./scale";
import { type Kind, KINDS, resultOf, type Server, type Settings, startServer, threadsOf } from "./server";
import { type Operation, operationText } from "./simulate/run";

type Props = {
  server: Server;
  onRun: (operation: Operation) => void;
  onReset: (server: Server) => void;
  onExample: (example: Example) => void;
};

export const KIND_TEXTS: Record<Kind, string> = {
  secondary: "セカンダリインデックス",
  "same order": "主キーの順が変わらない作り直し",
  "new order": "主キーの順が変わる作り直し (主キーを c にする)",
};

function Chooser({ server, onReset }: Pick<Props, "server" | "onReset">) {
  const { kind, settings, previous } = server;
  // A build that has come to its end stays on show as the one to compare with
  const startWith = (one: Kind, part: Partial<Settings> = {}) =>
    onReset(startServer(one, { ...settings, ...part }, resultOf(server) ?? previous));
  const typed = (text: string) => Math.min(MAX_FILL, Math.max(MIN_FILL, Math.trunc(Number(text)) || MIN_FILL));
  return (
    <>
      <div className="operate-row">
        <strong>作るもの</strong>
        {KINDS.map((one) => (
          <button key={one} type="button" aria-expanded={one === kind} onClick={() => startWith(one)}>
            {KIND_TEXTS[one]}
          </button>
        ))}
      </div>
      <div className="operate-row">
        <strong>ページを埋める割合</strong>
        {FILLS.map((fill) => (
          <button
            key={fill}
            type="button"
            aria-expanded={fill === settings.fill}
            onClick={() => startWith(kind, { fill })}
          >
            {fill}%
          </button>
        ))}
        <label>
          {MIN_FILL}〜{MAX_FILL} の値
          <input
            // The field takes a value when the reader leaves it, since every digit would start the build over
            key={settings.fill}
            type="number"
            min={MIN_FILL}
            max={MAX_FILL}
            defaultValue={settings.fill}
            onBlur={({ target }) => {
              const fill = typed(target.value);
              target.value = String(fill);
              if (fill !== settings.fill) startWith(kind, { fill });
            }}
            onKeyDown={({ key, currentTarget }) => key === "Enter" && currentTarget.blur()}
          />
        </label>
        <span className="operate-divider" />
        <label>
          レコードの大きさ
          <select
            value={settings.size}
            onChange={({ target }) =>
              startWith(kind, { size: SIZES.find((size) => size === Number(target.value)) ?? settings.size })
            }
          >
            {SIZES.map((size) => (
              <option key={size} value={size}>
                {size} バイト
              </option>
            ))}
          </select>
        </label>
        <label>
          構築に使うメモリ
          <select
            value={settings.memory}
            onChange={({ target }) =>
              startWith(kind, { memory: MEMORIES.find((one) => one === Number(target.value)) ?? settings.memory })
            }
          >
            {MEMORIES.map((memory) => (
              <option key={memory} value={memory}>
                {memoryText(memory)}
              </option>
            ))}
          </select>
        </label>
        <label>
          スレッドの数
          <select
            value={threadsOf(kind, settings)}
            disabled={kind === "same order"}
            onChange={({ target }) => startWith(kind, { threads: target.value === "1" ? 1 : 2 })}
          >
            <option>1</option>
            <option>2</option>
          </select>
        </label>
        {kind === "same order" && <span>順序を保つため、走査のスレッドは 1 つ</span>}
      </div>
    </>
  );
}

export function Controls({ server, onRun, onReset, onExample }: Props) {
  const isOver = server.next === "done";
  return (
    <div className="operate-controls">
      <Chooser server={server} onReset={onReset} />
      <div className="operate-row">
        <strong>構築</strong>
        <button type="button" disabled={isOver} onClick={() => onRun({ kind: "step" })}>
          {operationText(server, { kind: "step" })}
        </button>
        {!isOver && operationText(server, { kind: "stage" }) !== operationText(server, { kind: "step" }) && (
          <button type="button" onClick={() => onRun({ kind: "stage" })}>
            {operationText(server, { kind: "stage" })}
          </button>
        )}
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
        <button type="button" onClick={() => onReset(startServer())}>
          最初の状態に戻す
        </button>
        <span>
          作るものと設定を変えると、構築を最初からやり直す。作り終えた B+Tree のページの数は、比べるために残す
        </span>
      </div>
    </div>
  );
}
