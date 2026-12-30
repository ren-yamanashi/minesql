import { useRoute } from "../../route/route";
import { Player, usePlayer } from "../operate/player";
import { Controls } from "./controls";
import { type Example, examples } from "./examples";
import { Explanations, Scaled } from "./explanation";
import { flows } from "./model-text";
import { type Server, startServer } from "./server";
import { ServerView } from "./server-view";
import { operationText, run } from "./simulate/run";
import type { Frame } from "./simulate/trace";
import "../operate/page.css";
import "../rules/rules.css";
import "../rules/figures.css";
import "../rules/tables.css";
import "../operate/explanation.css";

/** The page starts over when a link names another example. */
export default function UndoOperatePage() {
  const named = useRoute().params.get("example");
  return <Operate key={named} named={named} />;
}

const playedOf = ({ server, operation }: Example) => ({
  before: server,
  title: operationText(operation),
  frames: run(server, operation),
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
        onRun={(operation) => player.play(latest, operationText(operation), run(latest, operation))}
        onReset={(server) => player.play(server, "", [])}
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
        <ul className="operate-legend undo-operate-legend">
          <li className="is-by-A">セッション A のトランザクション</li>
          <li className="is-by-B">セッション B のトランザクション</li>
          <li className="is-ended">終わったトランザクション</li>
          <li className="is-current">今のステートメントが書いた undo ログレコード</li>
          <li className="is-focused">このステップで見る場所</li>
          <li className="is-note">薄いマスは、戻し終えて、まだ切り捨てていない undo ログレコード</li>
          <li className="is-note">「前」は変更前の値。取り消し線は、削除マークが付いている値</li>
          <li className="is-note">
            薄い字のロールバックポインタは、終わったトランザクションの挿入 undo ログを指し、もう読まれない
          </li>
        </ul>
      </Player>
    </div>
  );
}
