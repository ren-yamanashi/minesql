import { useRoute } from "../../route/route";
import { Scaled } from "../ddl-log-operate/explanation";
import { flows } from "../ddl-log-operate/model-text";
import { Player, usePlayer } from "../operate/player";
import { Controls } from "./controls";
import { type Example, examples } from "./examples";
import { Explanations } from "./explanation";
import { scaled } from "./scale";
import { type Server, startServer } from "./server";
import { ServerView } from "./server-view";
import { operationText, run, runAll } from "./simulate/run";
import type { Frame } from "./simulate/trace";
import { METHOD_TEXTS } from "./statement";
import "../operate/page.css";
import "../rules/rules.css";
import "../rules/figures.css";
import "../rules/tables.css";
import "../operate/explanation.css";

/** The page starts over when a link names another example. */
export default function DdlAlterOperatePage() {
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
        onRun={(operation) => player.play(latest, operationText(latest, operation), run(latest, operation))}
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
        <ul className="operate-legend ddl-alter-legend">
          <li className="is-focused">この時点で見る場所</li>
          {Object.entries(METHOD_TEXTS).map(([method, text]) => (
            <li key={method} className={`is-${method}`}>
              {text}
            </li>
          ))}
          <li className="is-older">テーブルの行バージョンより古いレコード</li>
          <li className="is-kept">レコードに値が無く、定義に控えた既定値を使うところ</li>
          <li className="is-marked">中間テーブルの印</li>
          <li className="is-rest">まだ無いもの、入れ替えて別の名前にしたテーブル</li>
          <li className="is-gone">薄い文字と取り消し線: INSTANT で消したカラムと、レコードに残るその値</li>
          <li className="is-note">値なし: そのカラムの値を持たないレコード</li>
        </ul>
      </Player>
    </div>
  );
}
