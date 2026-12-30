import { useRoute } from "../../route/route";
import { Player, usePlayer } from "../operate/player";
import { Controls } from "./controls";
import { type Example, examples } from "./examples";
import { Explanations, Scaled } from "./explanation";
import { flows } from "./model-text";
import { NAMES } from "./scale";
import { type Server, startServer } from "./server";
import { ServerView } from "./server-view";
import { operationText, run, runAll } from "./simulate/run";
import type { Frame } from "./simulate/trace";
import "../operate/page.css";
import "../rules/rules.css";
import "../rules/figures.css";
import "../rules/tables.css";
import "../operate/explanation.css";

/** The page starts over when a link names another example. */
export default function TransactionOperatePage() {
  const named = useRoute().params.get("example");
  return <Operate key={named} named={named} />;
}

/** The title of one operation, or of all of an example with several. */
const playedOf = ({ title, server, operations }: Example) => ({
  before: server,
  title: operations.length === 1 ? operationText(operations[0]) : `例「${title}」の操作をする`,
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
        <ul className="operate-legend transaction-operate-legend">
          {NAMES.map((name) => (
            <li key={name} className={`is-by-${name}`}>
              {name} と、その ID とトランザクション番号
            </li>
          ))}
          <li className="is-ended">終わったトランザクションの ID とトランザクション番号</li>
          <li className="is-empty">状態が未開始のトランザクション。次の値と、次の undo ログレコードも破線で描く</li>
          <li className="is-savepoint">セーブポイント。ステートメントだけを戻すと、ここから右を戻す</li>
          <li className="is-done">済んだステップ</li>
          <li className="is-left">まだのステップ (文字も薄い)</li>
          <li className="is-focused">このステップで見る場所</li>
          <li className="is-note">暗黙のロックは、行ロックの数に数えない</li>
        </ul>
      </Player>
    </div>
  );
}
