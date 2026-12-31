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
export default function DdlInplaceOperatePage() {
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
        <ul className="operate-legend ddl-inplace-legend">
          <li className="is-focused">この時点で見る場所</li>
          <li className="is-t1">T1 と、T1 が変えた行</li>
          <li className="is-t2">T2 と、T2 が変えた行</li>
          <li className="is-insert">行ログの挿入の記録</li>
          <li className="is-update">行ログの更新の記録</li>
          <li className="is-delete">行ログの削除の記録</li>
          <li className="is-chosen">中身を下に出している行ログの記録</li>
          <li className="is-gone">
            薄い文字と取り消し線: 削除マークの付いた行とエントリー、適用し終えた行ログの記録、DDL
            のトランザクションが消した DDL ログの記録
          </li>
          <li className="is-done">終えた段</li>
          <li className="is-now">途中の段。DDL が失敗したときは、そこで止まった段</li>
          <li className="is-failed">DDL の失敗</li>
          <li className="is-rest">まだの段、まだ無いもの</li>
          <li className="is-unmet">橙の太字: 成り立たない条件</li>
          <li className="is-note">エントリーと、主キー (c, id) の値は、(c の値, id) の形で書く</li>
          <li className="is-note">「古いテーブル」は、作り直す前からある元のテーブル</li>
        </ul>
      </Player>
    </div>
  );
}
