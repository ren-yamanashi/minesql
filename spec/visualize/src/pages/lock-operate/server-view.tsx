import { useState } from "react";
import { GraphView } from "./graph-view";
import { LeafView, QueueView } from "./leaf-view";
import { recordOf, type Server, SUPREMUM } from "./server";
import type { Frame } from "./simulate/trace";
import "./server-view.css";

/** The leaf node over the wait queue of one record and the graph of the waits. */
export function ServerView({ server, frame }: { server: Server; frame?: Frame }) {
  // The record that the reader chose stays until the next step, which shows the one it is about
  const [chosen, setChosen] = useState<{ key: number; at?: Frame }>();
  const wanted = chosen !== undefined && chosen.at === frame ? chosen.key : frame?.queue;
  const isThere = wanted === SUPREMUM || (wanted !== undefined && recordOf(server, wanted) !== undefined);
  const key = isThere ? wanted : (server.records[0]?.key ?? SUPREMUM);
  const focus = frame?.focus ?? {};
  return (
    <div className="lock-server">
      <LeafView
        server={server}
        focus={focus}
        chosen={key}
        onChoose={(record) => setChosen({ key: record, at: frame })}
      />
      <QueueView server={server} focus={focus} chosen={key} />
      <GraphView server={server} focus={focus} walk={frame?.walk} />
    </div>
  );
}
