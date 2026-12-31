import { useState } from "react";
import { useRoute } from "../../route/route";
import { Scaled } from "../ddl-log-operate/explanation";
import { Player, usePlayer } from "../operate/player";
import { Controls } from "./controls";
import { examples } from "./examples";
import { Explanations } from "./explanation";
import { Legend } from "./legend";
import { flows } from "./model-text";
import { scaled, TABLE } from "./scale";
import { type Conditions, type Server, sqlOf } from "./server";
import { ServerView } from "./server-view";
import { run, startServer } from "./simulate/run";
import type { Frame } from "./simulate/trace";
import "../operate/page.css";
import "../rules/rules.css";
import "../rules/figures.css";
import "../rules/tables.css";
import "../operate/explanation.css";

/** The page starts over when a link names another example. */
export default function BoundaryOperatePage() {
  const named = useRoute().params.get("example");
  return <Operate key={named} named={named} />;
}

const TITLE = "SELECT で行を読む";

function Operate({ named }: { named: string | null }) {
  const { conditions: first } = examples.find(({ title }) => title === named) ?? examples[0];
  const [conditions, setConditions] = useState<Conditions>(first);
  const player = usePlayer<Server, Frame>(startServer(first, TABLE), () => ({
    before: startServer(first, TABLE),
    title: TITLE,
    frames: run(first, TABLE),
  }));
  const choose = (chosen: Conditions) => {
    setConditions(chosen);
    player.play(startServer(chosen, TABLE), TITLE, run(chosen, TABLE));
  };
  const { frame } = player;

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
        <p className="boundary-sql">
          <code>{sqlOf(conditions)}</code>
        </p>
        {frame !== undefined && <ServerView frame={frame} conditions={conditions} table={TABLE} />}
        <Legend />
      </Player>
    </div>
  );
}
