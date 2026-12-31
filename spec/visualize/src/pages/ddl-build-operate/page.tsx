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
import "../operate/page.css";
import "../rules/rules.css";
import "../rules/figures.css";
import "../rules/tables.css";
import "../operate/explanation.css";

/** The page starts over when a link names another example. */
export default function DdlBuildOperatePage() {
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
        <ServerView server={frame?.server ?? before} focus={frame?.focus} judged={frame?.judged} />
        {frame !== undefined && (
          <p className={`operate-output${frame.result === undefined ? "" : " is-returned"}`}>
            <strong>結果</strong>
            {frame.result ?? "まだ終わっていない"}
          </p>
        )}
        <ul className="operate-legend ddl-build-legend">
          <li className="is-focused">この時点で見る場所</li>
          <li className="is-entry">エントリーとレコード。数字は、作るインデックスの順を決める値</li>
          <li className="is-changed">この時点で入れたレコード</li>
          <li className="is-run">一時ファイルの中の、並べ替え済みの並び</li>
          <li className="is-filling">まだフラッシュリストに入れていないページ</li>
          <li className="is-listed">フラッシュリストにあるページ</li>
          <li className="is-written">書き出したページ</li>
          <li className="is-rest">まだレコードを入れていないルートのページ</li>
          <li className="is-used">ページの下の帯: 使った量</li>
          <li className="is-reserved">ページの下の帯: 空けておく量</li>
          <li className="is-free">ページの下の帯: 使える空き</li>
          <li className="is-note">薄い行は、読み終えた行</li>
          <li className="is-note">
            矢印は、ノードポインタが指す子のページ。横の線は、互いのページ番号を持つ左右のページ
          </li>
          <li className="is-note">レコードの幅は、大きさに比例する。ただし、数字が読める幅より狭くはしない</li>
        </ul>
      </Player>
    </div>
  );
}
