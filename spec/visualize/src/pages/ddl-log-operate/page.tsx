import { useRoute } from "../../route/route";
import { Player, usePlayer } from "../operate/player";
import { Controls } from "./controls";
import { type Example, examples } from "./examples";
import { Explanations, Scaled } from "./explanation";
import { flows } from "./model-text";
import { scaled } from "./scale";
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
export default function DdlLogOperatePage() {
  const named = useRoute().params.get("example");
  return <Operate key={named} named={named} />;
}

const playedOf = ({ title, server, operations }: Example) => ({
  before: server,
  title: `例「${title}」の操作をする`,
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
            <Scaled items={scaled} />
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
        <ul className="operate-legend ddl-log-legend">
          <li className="is-focused">この時点で見る場所</li>
          <li className="is-left">削除に失敗して残ったファイル</li>
          <li className="is-inserted">DDL のトランザクションが挿入した記録。コミットするまで確定しない</li>
          <li className="is-deleted">
            DDL のトランザクションが消した記録 (薄い文字と取り消し線)。ロールバックすると、元に戻る
          </li>
          <li className="is-current">操作しているスレッド</li>
          <li className="is-done">終えたステップ</li>
          <li className="is-rest">まだのステップ、止まっているサーバーのメモリ</li>
          <li className="is-note">名前の後の括弧の中は、テーブル ID</li>
        </ul>
      </Player>
    </div>
  );
}
