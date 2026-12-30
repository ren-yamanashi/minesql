import { useRoute } from "../../route/route";
import { Player, usePlayer } from "../operate/player";
import { Controls } from "./controls";
import { type Example, examples } from "./examples";
import { Explanations, Scaled } from "./explanation";
import { flows } from "./model-text";
import { type Server, startServer } from "./server";
import { ServerView } from "./server-view";
import { type Operation, operationText, run, runAll } from "./simulate/run";
import type { Frame } from "./simulate/trace";
import "../operate/page.css";
import "./page.css";

/** The page starts over when a link names another example. */
export default function RecoveryOperatePage() {
  const named = useRoute().params.get("example");
  return <Operate key={named} named={named} />;
}

const playedOf = ({ server, operations, name }: Example) => ({
  before: server,
  title: name ?? operationText(operations[0]),
  frames: runAll(server, operations),
});

function Operate({ named }: { named: string | null }) {
  const example = examples.find(({ title }) => title === named);
  const player = usePlayer<Server, Frame>(startServer(), () => example && playedOf(example));
  const { before, frames, frame } = player;
  const showExample = (one: Example) => {
    const { before: server, title, frames: shown } = playedOf(one);
    player.play(server, title, shown);
  };
  // An operation takes the server that the one before leaves, even when the reader has not reached its last step
  const latest = frames.at(-1)?.server ?? before;

  return (
    <div className="operate">
      <Controls
        server={latest}
        onRun={(operation: Operation) => player.play(latest, operationText(operation), run(latest, operation))}
        onReset={(next) => player.play(next, "", [])}
        onExample={showExample}
      />
      <Player
        flows={flows}
        player={player}
        explanations={
          <>
            <Explanations rules={frame?.rules} />
            <Scaled />
          </>
        }
      >
        <ServerView server={frame?.server ?? before} focus={frame?.focus} />
        {frame !== undefined && (
          <p className={`operate-output${frame.result === undefined ? "" : " is-returned"}`}>
            <strong>結果</strong>
            {frame.result ?? "まだ終わっていない"}
          </p>
        )}
        <ul className="operate-legend recovery-operate-legend">
          <li className="is-by">トランザクションの変更 (色はトランザクションごと)。「前」は変更前の値</li>
          <li className="is-dirty">ダーティーページ</li>
          <li className="is-torn">破損したページ</li>
          <li className="is-skipped">適用しない redo ログレコード</li>
        </ul>
      </Player>
    </div>
  );
}
