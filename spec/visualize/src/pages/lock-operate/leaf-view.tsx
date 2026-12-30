import type { CSSProperties } from "react";
import { NAMES } from "./scale";
import {
  closeSpaces,
  implicitOwner,
  type Kind,
  keyText,
  KIND_NAMES,
  type LeafRecord,
  locksOf,
  type RowLock,
  type Server,
  SUPREMUM,
} from "./server";
import type { Focus } from "./simulate/trace";

const focusClass = (isFocused: boolean): string => (isFocused ? " is-focused" : "");

/** Two columns for every record, the gap before it and the record itself, after the names of the locks. */
const gapColumn = (at: number): number => at * 2 + 2;

const SPANS: Record<Kind, { from: number; width: number }> = {
  record: { from: 1, width: 1 },
  gap: { from: 0, width: 1 },
  "next-key": { from: 0, width: 2 },
  "insert-intention": { from: 0, width: 1 },
};

function RecordHead({ server, record, isFocused, isChosen, onChoose }: HeadProps) {
  const owner = record === undefined ? undefined : implicitOwner(server, record.key);
  const classes = `lock-record${focusClass(isFocused)}${isChosen ? " is-chosen" : ""}`;
  return (
    <button type="button" className={classes} aria-pressed={isChosen} onClick={onChoose}>
      {record === undefined ? (
        <strong>上端</strong>
      ) : (
        <>
          <strong>{record.isDeleted ? <del>{record.key}</del> : record.key}</strong>
          <span className={`lock-id${owner === undefined ? "" : ` is-implicit is-by-${owner}`}`}>ID {record.by}</span>
        </>
      )}
    </button>
  );
}
type HeadProps = {
  server: Server;
  record?: LeafRecord;
  isFocused: boolean;
  isChosen: boolean;
  onChoose: () => void;
};

/** A lock on the end of the page protects the gap alone, of whichever kind it is. */
const spanOf = (kind: Kind, key: number) => SPANS[key === SUPREMUM ? "gap" : kind];

function Lane({ lock, keys, row, isFocused }: { lock: RowLock; keys: number[]; row: number; isFocused: boolean }) {
  return (
    <>
      <span
        className={`lock-lane is-by-${lock.owner}${focusClass(isFocused)}`}
        style={{ gridRow: row, gridColumn: "1 / -1" }}
      >
        {lock.owner} {lock.mode} {KIND_NAMES[lock.kind]}
      </span>
      {lock.keys.length === 0 && (
        <span className="lock-bitless" style={{ gridRow: row, gridColumn: "2 / -1" }}>
          ビットがすべて下りていて、どのレコードも守っていない
        </span>
      )}
      {lock.keys.map((key) => (
        <span
          key={key}
          className={`lock-band is-by-${lock.owner}${lock.isWaiting ? " is-waiting" : ""}`}
          style={{
            gridRow: row,
            gridColumn: `${gapColumn(keys.indexOf(key)) + spanOf(lock.kind, key).from} / span ${spanOf(lock.kind, key).width}`,
          }}
        >
          {lock.isWaiting ? "待ち" : lock.mode}
        </span>
      ))}
    </>
  );
}

type Props = { server: Server; focus: Focus; chosen: number; onChoose: (key: number) => void };

/** The records of the leaf node in the order of the keys, over one lane for every lock with the bits it has set. */
export function LeafView({ server, focus, chosen, onChoose }: Props) {
  const keys = [...server.records.map(({ key }) => key), SUPREMUM];
  const lanes = NAMES.flatMap((name) => locksOf(server, name).toSorted((one, other) => one.no - other.no));
  const style = { "--columns": keys.length } as CSSProperties;
  return (
    <section>
      <h3>
        リーフノードのレコードと、行ロック <small>レコードを押すと、その待機キューを下に示す</small>
      </h3>
      <div className="lock-leaf" style={style}>
        <span className="lock-head" style={{ gridRow: 1, gridColumn: 1 }}>
          レコード
        </span>
        {keys.map((key, at) => (
          <div key={key} className="lock-cell" style={{ gridRow: 1, gridColumn: gapColumn(at) + 1 }}>
            <RecordHead
              server={server}
              record={server.records[at]}
              isFocused={focus.keys?.includes(key) ?? false}
              isChosen={chosen === key}
              onChoose={() => onChoose(key)}
            />
          </div>
        ))}
        {lanes.map((lock, at) => (
          <Lane
            key={lock.no}
            lock={lock}
            keys={keys}
            row={at + 2}
            isFocused={focus.locks?.includes(lock.no) ?? false}
          />
        ))}
      </div>
      {lanes.length === 0 && <p className="lock-none">ロックテーブルに、行ロックは無い</p>}
    </section>
  );
}

/** The wait queue of one record, with what decides who is granted first. */
export function QueueView({ server, focus, chosen }: Omit<Props, "onChoose">) {
  const queue = server.locks.filter(({ keys }) => keys.includes(chosen));
  return (
    <section>
      <h3>
        {closeSpaces(`${keyText(chosen)} の待機キュー`)} <small>左が先頭</small>
      </h3>
      <ol className="lock-queue">
        {queue.map((lock) => {
          // The locks of a transaction outlive it for the steps that release them
          const transaction = server.transactions[lock.owner];
          const wait = transaction?.wait;
          const target = wait === undefined ? "待ちスロットに入る前" : `待ちの相手 ${wait.target}`;
          const state = lock.isWaiting ? `待っている。重み ${transaction?.weight}、${target}` : "付与済み";
          return (
            <li
              key={lock.no}
              className={`lock-queued is-by-${lock.owner}${lock.isWaiting ? " is-waiting" : ""}${focusClass(focus.locks?.includes(lock.no) ?? false)}`}
            >
              <strong>
                {lock.owner} {lock.mode} {KIND_NAMES[lock.kind]}
              </strong>
              <span>{state}</span>
            </li>
          );
        })}
        {queue.length === 0 && <li className="lock-none">行ロックは無い</li>}
      </ol>
    </section>
  );
}
