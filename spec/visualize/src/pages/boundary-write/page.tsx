import { useState } from "react";
import { useRoute } from "../../route/route";
import { Explanations } from "../boundary-operate/explanation";
import { flows } from "../boundary-operate/model-text";
import { Scaled } from "../ddl-log-operate/explanation";
import { Player, usePlayer } from "../operate/player";
import { Controls } from "./controls";
import { examples } from "./examples";
import { Legend } from "./legend";
import { scaled } from "./scale";
import { type Conditions, newServer, type Server, sqlOf, statementsOf } from "./server";
import { ServerView } from "./server-view";
import { run } from "./simulate/run";
import type { Frame } from "./simulate/trace";
import "../operate/page.css";
import "../rules/rules.css";
import "../rules/figures.css";
import "../rules/tables.css";
import "../operate/explanation.css";

/** The page starts over when a link names another example. */
export default function BoundaryWritePage() {
  const named = useRoute().params.get("example");
  return <Operate key={named} named={named} />;
}

const TITLE = "INSERT・UPDATE・DELETE で行を書く";

function Operate({ named }: { named: string | null }) {
  const { conditions: first } = examples.find(({ title }) => title === named) ?? examples[0];
  const [conditions, setConditions] = useState<Conditions>(first);
  const player = usePlayer<Server, Frame>(newServer(), () => ({
    before: newServer(),
    title: TITLE,
    frames: run(first),
  }));
  const choose = (chosen: Conditions) => {
    setConditions(chosen);
    player.play(newServer(), TITLE, run(chosen));
  };
  const { frame } = player;
  const sql = sqlOf(conditions);

  return (
    <div className="operate boundary-page">
      <Controls conditions={conditions} onChange={choose} />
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
        <ol className="write-sql">
          {statementsOf(conditions).map((statement) => (
            <li key={statement} className={statement === sql ? "is-chosen" : undefined}>
              <code>{statement}</code>
            </li>
          ))}
        </ol>
        {frame !== undefined && <ServerView frame={frame} />}
        <Legend />
      </Player>
    </div>
  );
}
