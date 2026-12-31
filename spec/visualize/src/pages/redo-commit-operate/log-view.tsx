import { copiedLsn, currentLsn, type Log, type MtrKind, type Transaction } from "./log";
import { CARD, CHIP, HEIGHT, ROW, WIDTH } from "./place";
import type { Focus } from "./simulate/trace";
import { Strip } from "./strip";
import "./log-view.css";

/** `last` is the kind of the last mini-transaction of the transaction, or nothing before its first one. */
function stateText({ state, latched, commitLsn }: Transaction, last?: MtrKind): string {
  switch (state) {
    case "idle":
      return "まだ何も変更していない";
    case "copying":
      return `${latched} の X ラッチを持ち、まだコピーしていない`;
    case "active":
      if (latched !== undefined) return `${latched} の X ラッチを持つ`;
      return last === "undo" ? "undo ログレコードを書いた。まだコミットしていない" : "変更した。まだコミットしていない";
    case "waiting":
      return `LSN ${commitLsn} までの同期を待っている`;
    case "committed":
      return `コミットの完了を返した (LSN ${commitLsn})`;
  }
}

function Card({ transaction, last, isFocused }: { transaction: Transaction; last?: MtrKind; isFocused: boolean }) {
  const { id, state } = transaction;
  const x = ROW.x + (id - 1) * (CARD.width + CARD.gap);
  return (
    <g className={`redo-card is-by-${id} is-${state}${isFocused ? " is-focused" : ""}`}>
      <rect x={x} y={CARD.y} width={CARD.width} height={CARD.height} rx="6" />
      <text className="redo-card-name" x={x + 12} y={CARD.y + 23}>
        トランザクション {id} (T{id})
      </text>
      <text x={x + 12} y={CARD.y + 43}>
        {stateText(transaction, last)}
      </text>
    </g>
  );
}

/** The transactions over the places that their redo log goes through, on one scale of the LSN. */
export function LogView({ log, focus = {} }: { log: Log; focus?: Focus }) {
  const isLost = log.crash !== undefined;
  const isOn = (part: string) => focus.parts?.some((one) => one === part) ?? false;
  return (
    <div className="redo-log">
      <svg viewBox={`0 0 ${WIDTH} ${HEIGHT}`} role="img" aria-label="redo ログの状態">
        <text className="redo-name" x="8" y={CARD.y + 34}>
          トランザクション
        </text>
        {log.transactions.map((one) => (
          <Card
            key={one.id}
            transaction={one}
            last={log.mtrs.findLast(({ by }) => by === one.id)?.kind}
            isFocused={focus.transactions?.includes(one.id) ?? false}
          />
        ))}

        <rect
          className={`redo-list${isOn("flush-list") ? " is-focused" : ""}`}
          x="0"
          y={CHIP.y - 8}
          width={WIDTH}
          height={CHIP.height + 16}
          rx="6"
        />
        <text className="redo-name" x="8" y={CHIP.y + 16}>
          フラッシュリスト
        </text>
        <text className={`redo-note${isLost ? " is-lost" : ""}`} x="8" y={CHIP.y + 32}>
          {isLost ? "失われた" : "左が先頭"}
        </text>
        {log.flush.length === 0 && (
          <text className="redo-note" x={ROW.x + 4} y={CHIP.y + 23}>
            ダーティーページは無い
          </text>
        )}
        {log.flush.map(({ page, lsn, newest }, at) => (
          <g key={page} className={`redo-chip${isLost ? " is-lost" : ""}`}>
            <rect x={ROW.x + at * (CHIP.width + CHIP.gap)} y={CHIP.y} width={CHIP.width} height={CHIP.height} rx="4" />
            <text x={ROW.x + at * (CHIP.width + CHIP.gap) + CHIP.width / 2} y={CHIP.y + 15}>
              {page}
            </text>
            <text x={ROW.x + at * (CHIP.width + CHIP.gap) + CHIP.width / 2} y={CHIP.y + 30}>
              最初の変更の LSN {lsn}
            </text>
            <text x={ROW.x + at * (CHIP.width + CHIP.gap) + CHIP.width / 2} y={CHIP.y + 45}>
              最新の変更の LSN {newest}
            </text>
          </g>
        ))}

        <Strip
          part="log-buffer"
          name="ログバッファ"
          place="サーバーのメモリ"
          log={log}
          upTo={copiedLsn(log)}
          mark="隙間なくコピーし終えた位置"
          isFocused={isOn("log-buffer")}
          isLost={isLost}
        />
        <Strip
          part="os-buffer"
          name="OS のバッファ"
          place="OS のメモリ"
          log={log}
          upTo={log.written}
          mark="書き込みが済んだ LSN"
          isFocused={isOn("os-buffer")}
          isLost={log.crash === "os"}
        />
        <Strip
          part="disk"
          name="redo ログファイル"
          place="ディスク"
          log={log}
          upTo={log.synced}
          mark="同期が済んだ LSN"
          isFocused={isOn("disk")}
          isLost={false}
        />
      </svg>
      <p className="redo-log-lsn">
        今の LSN <strong>{currentLsn(log)}</strong>
      </p>
    </div>
  );
}
