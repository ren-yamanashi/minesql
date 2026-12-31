import { useState } from "react";
import { useRoute } from "../../route/route";
import { Player, usePlayer } from "../operate/player";
import { Controls } from "./controls";
import { type Example, examples } from "./examples";
import { Explanations, Scaled } from "./explanation";
import { type Log, startLog } from "./log";
import { LogView } from "./log-view";
import { redoFlows } from "./model-text";
import { DEFAULT_LOAD, type Load, type TransactionId } from "./scale";
import { type Operation, operationText, run } from "./simulate/run";
import type { Frame } from "./simulate/trace";
import "../operate/page.css";
import "./page.css";

/** The page starts over when a link names another example. */
export default function RedoCommitOperatePage() {
  const named = useRoute().params.get("example");
  return <Operate key={named} named={named} />;
}

/** What the commit of an example runs with. */
const loadOf = (operation?: Operation): Load | undefined =>
  operation?.kind === "commit" ? (operation.load ?? DEFAULT_LOAD) : undefined;

const playedOf = (log: Log, operation: Operation) => ({
  before: log,
  title: operationText(operation),
  frames: run(log, operation),
});

function Operate({ named }: { named: string | null }) {
  const example = examples.find(({ title }) => title === named);
  const player = usePlayer<Log, Frame>(startLog(), () => example && playedOf(example.log, example.operation));
  const [chosen, setChosen] = useState<TransactionId>(1);
  const [load, setLoad] = useState<Load>(loadOf(example?.operation) ?? DEFAULT_LOAD);
  const { before, frames, frame } = player;
  const start = (log: Log, operation: Operation) => player.play(log, operationText(operation), run(log, operation));
  // An operation takes the redo log that the one before leaves, even when the reader has not reached its last step
  const latest = frames.at(-1)?.log ?? before;

  return (
    <div className="operate">
      <Controls
        log={latest}
        chosen={chosen}
        onChoose={setChosen}
        load={load}
        onLoad={setLoad}
        onRun={(operation) => start(latest, operation)}
        onReset={(next) => player.play(next, "", [])}
        onExample={({ log, operation }: Example) => {
          // The field shows the values that the example commits with
          setLoad(loadOf(operation) ?? load);
          start(log, operation);
        }}
      />
      <Player
        flows={redoFlows}
        player={player}
        explanations={
          <>
            <Explanations rules={frame?.rules} />
            <Scaled />
          </>
        }
      >
        <LogView log={frame?.log ?? before} focus={frame?.focus} />
        {frame !== undefined && (
          <p className={`operate-output${frame.result === undefined ? "" : " is-returned"}`}>
            <strong>結果</strong>
            {frame.result ?? "まだ終わっていない"}
          </p>
        )}
        <ul className="operate-legend redo-operate-legend">
          <li className="is-copied">
            コピーし終えた redo ログレコード (色はトランザクションごと。redo ログレコードの先頭に、トランザクション ID
            は無い)
          </li>
          <li className="is-gap">予約しただけの領域</li>
          <li className="is-edge">ログブロックのヘッダーとチェックサム</li>
        </ul>
      </Player>
    </div>
  );
}
