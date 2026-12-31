import { useState } from "react";
import { useRoute } from "../../route/route";
import { Player, usePlayer } from "../operate/player";
import { BlockDetail } from "./block-detail";
import { Controls } from "./controls";
import { type Example, examples, startingPool } from "./examples";
import { Explanations, Scaled } from "./explanation";
import { bufferFlows } from "./model-text";
import { blockOf, type Pool } from "./pool";
import { AHEAD_TAG, PoolView } from "./pool-view";
import { type Operation, operationText, run } from "./simulate/run";
import type { Frame } from "./simulate/trace";
import "../operate/page.css";
import "./page.css";

/** The page starts over when a link names another example. */
export default function BufferOperatePage() {
  const named = useRoute().params.get("example");
  return <Operate key={named} named={named} />;
}

const playedOf = (pool: Pool, operation: Operation) => ({
  before: pool,
  title: operationText(operation),
  frames: run(pool, operation),
});

function Operate({ named }: { named: string | null }) {
  const example = examples.find(({ title }) => title === named);
  const player = usePlayer<Pool, Frame>(startingPool, () => example && playedOf(example.pool, example.operation));
  const [pageInput, setPageInput] = useState("9");
  const { before, frames, frame } = player;
  const start = (pool: Pool, operation: Operation) => player.play(pool, operationText(operation), run(pool, operation));
  // An operation takes the pool that the one before leaves, even when the reader has not reached its last step
  const latest = frames.at(-1)?.pool ?? before;
  const pool = frame?.pool ?? before;
  const looked = frame?.focus?.blocks?.[0];

  return (
    <div className="operate">
      <Controls
        pool={latest}
        pageInput={pageInput}
        isWoken={latest.isWoken ?? false}
        onPageInput={setPageInput}
        onRun={(operation) => start(latest, operation)}
        onReset={(next) => player.play(next, "", [])}
        onExample={({ pool: next, operation }: Example) => start(next, operation)}
      />
      <Player
        flows={bufferFlows}
        player={player}
        explanations={
          <>
            <Explanations rules={frame?.rules} />
            <Scaled />
          </>
        }
      >
        <PoolView pool={pool} focus={frame?.focus} />
        {looked === undefined ? (
          <p className="buffer-operate-detail">ブロックを見る時点では、ここにブロックの中が出る</p>
        ) : (
          <BlockDetail block={blockOf(pool, looked)} isReady={pool.ready === looked} />
        )}
        {frame !== undefined && (
          <p className={`operate-output${frame.result === undefined ? "" : " is-returned"}`}>
            <strong>結果</strong>
            {frame.result ?? "まだ終わっていない"}
          </p>
        )}
        <ul className="operate-legend buffer-operate-legend">
          <li className="is-focused">この時点で見ているブロック</li>
          <li className="is-scanned">LRU リストの末尾から走査したブロック</li>
          <li className="is-dirty">ダーティーページのブロック (ディスクより新しい)</li>
          <li className="is-empty">ページが入っていないブロック</li>
          <li className="is-ahead" data-tag={AHEAD_TAG}>
            先読みで読み込まれて、まだアクセスされていないブロック
          </li>
        </ul>
      </Player>
    </div>
  );
}
