import { useRoute } from "../../route/route";
import { Scaled } from "../ddl-log-operate/explanation";
import { Player, usePlayer } from "../operate/player";
import { Explanations } from "../tablespace-operate/explanation";
import { flows } from "../tablespace-operate/model-text";
import { Controls } from "./controls";
import { firstServer, type Server } from "./disk";
import { type Example, examples } from "./examples";
import { scaled } from "./scale";
import { ServerView } from "./server-view";
import { type Operation, operationText, run } from "./simulate/run";
import type { Frame } from "./simulate/trace";
import "../operate/page.css";

/** The page starts over when a link names another example. */
export default function TablespaceFileOperatePage() {
  const named = useRoute().params.get("example");
  return <Operate key={named} named={named} />;
}

const playedOf = (server: Server, operation: Operation) => ({
  before: server,
  title: operationText(operation, server),
  frames: run(server, operation),
});

function Operate({ named }: { named: string | null }) {
  const example = examples.find(({ title }) => title === named);
  const player = usePlayer<Server, Frame>(firstServer(), () => example && playedOf(example.server, example.operation));
  const { before, frames, frame } = player;
  const start = (server: Server, operation: Operation) =>
    player.play(server, operationText(operation, server), run(server, operation));
  // An operation takes the state that the one before leaves, even when the reader has not reached its last step
  const latest = frames.at(-1)?.server ?? before;

  return (
    <div className="operate">
      <Controls
        server={latest}
        onRun={(operation) => start(latest, operation)}
        onReset={(next) => player.play(next, "", [])}
        onExample={({ server, operation }: Example) => start(server, operation)}
      />
      <Player
        flows={flows}
        player={player}
        explanations={
          <>
            <Explanations rules={frame?.rules} />
            <Scaled items={scaled} />
          </>
        }
      >
        <ServerView server={frame?.server ?? before} focus={frame?.focus} found={frame?.found} />
        {frame !== undefined && (
          <p className={`operate-output${frame.result === undefined ? "" : " is-returned"}`}>
            <strong>結果</strong>
            {frame.result ?? "まだ終わっていない"}
          </p>
        )}
        <ul className="operate-legend files-legend">
          <li>この時点で見る場所</li>
          <li className="is-file">この時点で見るファイル</li>
          <li className="is-seen">この時点で見る値</li>
          <li className="is-used">使用中のページ</li>
          <li className="is-free">空きのページ</li>
        </ul>
      </Player>
    </div>
  );
}
