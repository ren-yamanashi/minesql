import { useRoute } from "../../route/route";
import { Player, usePlayer } from "../operate/player";
import { Controls } from "./controls";
import { type Example, examples } from "./examples";
import { Explanations, Scaled } from "./explanation";
import { flows } from "./model-text";
import { type Operation, operationText, run } from "./simulate/run";
import type { Frame } from "./simulate/trace";
import { type Space, startSpace } from "./space";
import { SpaceView } from "./space-view";
import "../operate/page.css";
import "./page.css";

/** The page starts over when a link names another example. */
export default function TablespaceOperatePage() {
  const named = useRoute().params.get("example");
  return <Operate key={named} named={named} />;
}

const playedOf = (space: Space, operation: Operation) => ({
  before: space,
  title: operationText(operation),
  frames: run(space, operation),
});

function Operate({ named }: { named: string | null }) {
  const example = examples.find(({ title }) => title === named);
  const player = usePlayer<Space, Frame>(startSpace(), () => example && playedOf(example.space, example.operation));
  const { before, frames, frame } = player;
  const start = (space: Space, operation: Operation) =>
    player.play(space, operationText(operation), run(space, operation));
  // An operation takes the state that the one before leaves, even when the reader has not reached its last step
  const latest = frames.at(-1)?.space ?? before;

  return (
    <div className="operate">
      <Controls
        space={latest}
        onRun={(operation) => start(latest, operation)}
        onReset={(next) => player.play(next, "", [])}
        onExample={({ space, operation }: Example) => start(space, operation)}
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
        <SpaceView space={frame?.space ?? before} focus={frame?.focus} />
        {frame !== undefined && (
          <p className={`operate-output${frame.result === undefined ? "" : " is-returned"}`}>
            <strong>結果</strong>
            {frame.result ?? "まだ終わっていない"}
          </p>
        )}
        <ul className="operate-legend tablespace-operate-legend">
          <li className="is-leaf">リーフノード用の segment のページ</li>
          <li className="is-branch">ブランチノード用の segment のページ</li>
          <li className="is-management">空きを管理するページ</li>
          <li className="is-free">空きのページ</li>
          <li className="is-unready">extent 記述子を初期化していないページ</li>
        </ul>
      </Player>
    </div>
  );
}
