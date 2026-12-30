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
export default function LockOperatePage() {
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
        <ServerView server={frame?.server ?? before} frame={frame} />
        {frame !== undefined && (
          <p className={`operate-output${frame.result === undefined ? "" : " is-returned"}`}>
            <strong>結果</strong>
            {frame.result ?? "まだ終わっていない"}
          </p>
        )}
        <ul className="operate-legend lock-operate-legend">
          {NAMES.map((name) => (
            <li key={name} className={`is-by-${name}`}>
              {name} の行ロック (付与済み)
            </li>
          ))}
          <li className="is-waiting">待っている行ロック</li>
          <li className="is-implicit is-by-T1">暗黙のロック (色は、その ID のトランザクション)</li>
          <li className="is-chosen">待機キューを示しているレコード</li>
          <li className="is-focused">このステップで見る場所</li>
          <li className="is-cycle">待ちの輪</li>
          <li className="is-note">
            行ロックは、1 つを 1 行に描く。帯は、レコードかその左のギャップのうち、守る範囲に付く
          </li>
          <li className="is-note">
            上端は、レコードのリストの終わりに置く、行を持たないレコード。上端の行ロックは、ギャップだけを守る
          </li>
          <li className="is-note">
            ビットがすべて下りた行ロックは、どのレコードも守らないが、帯の無い行として残り、和にも数える
          </li>
          <li className="is-note">取り消し線は、削除マーク</li>
          <li className="is-note">枠が破線のトランザクションは、始まっていないか、終わっている</li>
          <li className="is-note">「和」は、犠牲者を選ぶときに比べる、undo ログレコードの数と行ロックの数の和</li>
          <li className="is-note">「色」は、輪を探すときに付けた色の番号</li>
        </ul>
      </Player>
    </div>
  );
}
