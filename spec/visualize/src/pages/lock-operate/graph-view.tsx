import { type Name, NAMES } from "./scale";
import { locksOf, type Server, sumOf } from "./server";
import type { Focus, Walk } from "./simulate/trace";
import "./graph-view.css";

const WIDTH = 960;
const HEIGHT = 196;
const NODE = { width: 210, height: 106, top: 45 };
/** The distance between the left sides of two nodes. */
const STEP = 250;

const left = (at: number): number => at * STEP;
const middle = (at: number): number => left(at) + NODE.width / 2;

/**
 * The arrow from a waiting transaction to the one it waits for. The arrows to the right go over the nodes and the ones
 * to the left go under them, and every arrow ends at a place of its own.
 */
function edgePath(from: number, to: number): string {
  const isRight = to > from;
  const side = isRight ? -1 : 1;
  const y = isRight ? NODE.top : NODE.top + NODE.height;
  const depth = y + side * (10 + 11 * Math.abs(to - from));
  const start = middle(from) - side * 12;
  const end = middle(to) + side * (30 + 14 * Math.abs(to - from));
  return `M${start} ${y} V${depth} H${end} V${y + side * 3}`;
}

/** What the transaction does about a wait. Its waiting lock is there a step before it enters a slot. */
function stateOf(server: Server, name: Name): string {
  const { wait, weight, paused } = server.transactions[name]!;
  if (wait !== undefined) return `${server.clock - wait.since} 秒待っている。重み ${weight}`;
  if (paused !== undefined) return "待ちが終わり、続きを進める前";
  return locksOf(server, name).some(({ isWaiting }) => isWaiting) ? "待ちスロットに入る前" : "待っていない";
}

/** The lines of a node, which say what the thread adds up and compares. */
function linesOf(server: Server, name: Name): string[] {
  const transaction = server.transactions[name];
  if (transaction === undefined) return ["トランザクションは無い"];
  const { id, level, undo } = transaction;
  const sum = sumOf(server, name);
  return [
    `ID ${id}、${level}`,
    `undo ログレコード ${undo.length} 件`,
    `行ロック ${sum - undo.length} つ。和は ${sum}`,
    stateOf(server, name),
  ];
}

type NodeProps = { server: Server; name: Name; at: number; isFocused: boolean; color?: number };

function Node({ server, name, at, isFocused, color }: NodeProps) {
  const isGone = server.transactions[name] === undefined;
  return (
    <g className={`lock-node ${isGone ? "is-empty" : `is-by-${name}`}${isFocused ? " is-focused" : ""}`}>
      <rect x={left(at) + 1.5} y={NODE.top} width={NODE.width} height={NODE.height} rx={6} />
      <text x={left(at) + 10} y={NODE.top + 19} className="is-name">
        {name}
      </text>
      {color !== undefined && (
        <text x={left(at) + NODE.width - 8} y={NODE.top + 19} textAnchor="end" className="is-color">
          色 {color}
        </text>
      )}
      {linesOf(server, name).map((line, index) => (
        <text key={line} x={left(at) + 10} y={NODE.top + 38 + index * 18}>
          {line}
        </text>
      ))}
    </g>
  );
}

/** The transactions, with an arrow from every one that waits to the one it waits for. */
export function GraphView({ server, focus, walk }: { server: Server; focus: Focus; walk?: Walk }) {
  return (
    <section>
      <h3>
        待ちのグラフ{" "}
        <small>
          矢印は、待っているトランザクションから待ちの相手へ引く。時刻 {server.clock} 秒、予約の総数{" "}
          {server.reservations}
        </small>
      </h3>
      <svg viewBox={`0 0 ${WIDTH + 2} ${HEIGHT}`} className="lock-graph" role="img" aria-label="待ちのグラフ">
        <defs>
          <marker id="lock-arrow" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto">
            <path d="M0 0L8 4L0 8z" />
          </marker>
          <marker id="lock-cycle" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="5" markerHeight="5" orient="auto">
            <path d="M0 0L8 4L0 8z" className="is-cycle" />
          </marker>
        </defs>
        {NAMES.map((name, at) => (
          <Node
            key={name}
            server={server}
            name={name}
            at={at}
            isFocused={focus.names?.includes(name) ?? false}
            color={walk?.colors[name]}
          />
        ))}
        {NAMES.map((name, at) => {
          const target = server.transactions[name]?.wait?.target;
          if (target === undefined) return null;
          const isCycle = (walk?.cycle?.includes(name) && walk.cycle.includes(target)) ?? false;
          return (
            <path
              key={name}
              d={edgePath(at, NAMES.indexOf(target))}
              className={`lock-edge${isCycle ? " is-cycle" : ""}`}
              markerEnd={`url(#${isCycle ? "lock-cycle" : "lock-arrow"})`}
            />
          );
        })}
      </svg>
    </section>
  );
}
