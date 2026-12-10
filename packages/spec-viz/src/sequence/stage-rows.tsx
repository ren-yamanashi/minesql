import { type ReactNode, use, useLayoutEffect, useRef } from "react";
import texts from "virtual:ui-texts";
import { allSteps, type PageMessage, type PageNode, type PageStep } from "../../site/sequences.ts";
import { fill } from "../../site/ui-texts.ts";
import { Button } from "../ui/button.tsx";
import { Decor } from "../ui/decor.tsx";
import { PageLink } from "../ui/frame.tsx";
import { scrollBehavior } from "../ui/motion.ts";
import { NavigateContext } from "../ui/navigate.ts";
import { flight } from "./flight.ts";
import type { Visit } from "./walk.ts";

interface StageRowsProps {
  nodes: PageNode[];
  shown: Visit[];
  /** The visits of the walk with the choices made so far, up to the next choice to make. */
  path: Visit[];
  /** No choice is left to make: the steps off the path are of the branches not taken. */
  complete: boolean;
  /** The horizontal center of a participant on the stage. */
  centerOf: (id: string) => number;
  width: number;
  column: number;
  flies: boolean;
  onOpen: (message: PageMessage) => void;
}

/**
 * Every message and note of the diagram, a row each: still to come (faded), sent (kept), or the current one. The rows
 * of the branches not taken are left out: the steps off the path before its end, or all of them once no choice is left.
 * The rows of a `loop` are framed under its label whether the walk has reached them or not.
 */
export function StageRows({ nodes, shown, path, complete, centerOf, width, column, flies, onOpen }: StageRowsProps) {
  const reached = new Set(shown.map((visit) => visit.step));
  const current = shown.at(-1)?.step;
  const steps = allSteps(nodes);
  const onPath = new Set(path.map((visit) => visit.step));
  const pathEnd = Math.max(-1, ...path.map((visit) => steps.indexOf(visit.step)));
  const row = (step: PageStep): ReactNode[] => {
    const index = steps.indexOf(step);
    if (!onPath.has(step) && (complete || index < pathEnd)) return [];
    const state = step === current ? "current" : reached.has(step) ? "sent" : "upcoming";
    const centers = step.kind === "message" ? [step.from, step.to].map(centerOf) : step.over.map(centerOf);
    return [
      <Row
        key={index}
        step={step}
        state={state}
        centers={centers}
        width={width}
        column={column}
        flies={flies && state === "current"}
        count={shown.length}
        onOpen={onOpen}
      />,
    ];
  };
  const rows = (children: PageNode[]): ReactNode[] =>
    children.flatMap((node): ReactNode[] => {
      if (node.kind !== "block") return row(node);
      const inner = node.branches.flatMap((branch) => rows(branch.nodes));
      if (node.block !== "loop" || inner.length === 0) return inner;
      const first = allSteps([node])[0];
      return [
        <li className="stage-loop" key={`loop ${first ? steps.indexOf(first) : ""}`}>
          <span className="stage-loop-label">
            <span className="stage-frame-block">{node.block}</span> {node.branches[0]?.label}
          </span>
          <ol className="stage-loop-rows">{inner}</ol>
        </li>,
      ];
    });
  return <ol className="stage-rows">{rows(nodes)}</ol>;
}

interface RowProps {
  step: PageStep;
  state: "upcoming" | "sent" | "current";
  /** The centers of the sender and the receiver of a message, or of the participants a note is over. */
  centers: number[];
  width: number;
  column: number;
  flies: boolean;
  /** How many visits the walk has shown: the current row moves in anew at each of them. */
  count: number;
  onOpen: (message: PageMessage) => void;
}

function Row({ step, state, centers, width, column, flies, count, onOpen }: RowProps) {
  const navigate = use(NavigateContext);
  const label = useRef<HTMLDivElement>(null);
  const row = useRef<HTMLLIElement>(null);
  const [from = 0, to = from] = centers;
  const low = Math.min(...centers);
  const high = Math.max(...centers);
  const size = Math.min(width, Math.max(220, high - low + column * 0.5));
  const left = Math.min(Math.max((low + high) / 2 - size / 2, 0), width - size);
  const self = step.kind === "message" && from === to;
  useLayoutEffect(() => {
    if (state !== "current" || !row.current) return;
    const box = row.current.getBoundingClientRect();
    if (box.top < 64 || box.bottom > innerHeight) {
      row.current.scrollIntoView({ block: "nearest", behavior: scrollBehavior() });
    }
    if (flies && label.current && step.kind === "message") flight(label.current, from - (left + size / 2), self);
  }, [state, count, flies, from, left, size, self, step.kind]);

  const className = ["stage-row", `stage-row-${state}`, `stage-row-${step.kind}`].join(" ");
  if (step.kind === "note") {
    const { page } = step;
    return (
      <li className={className} ref={row}>
        <div
          className={page ? "stage-note stage-note-opens" : "stage-note"}
          style={{ marginLeft: left, width: size }}
          ref={label}
        >
          {page ? <span className="stage-note-text">{step.text}</span> : step.text}
          {page && navigate && (
            <PageLink className="stage-note-open" path={page.path} navigate={navigate}>
              {fill(texts.chrome.child, { title: page.title })}
            </PageLink>
          )}
        </div>
      </li>
    );
  }
  const opens = step.opens !== undefined && state !== "upcoming";
  const text = ["stage-message", ...(step.reply ? ["stage-message-reply"] : [])].join(" ");
  return (
    <li className={className} ref={row}>
      {self ? (
        <Decor className="stage-trail-self" style={{ left: from }}>
          ↻
        </Decor>
      ) : (
        <Decor
          className={`stage-trail ${to < from ? "stage-trail-back" : ""}`}
          style={{ left: low, width: high - low }}
        />
      )}
      <div className="stage-message-at" style={{ marginLeft: left, width: size }} ref={label}>
        {opens ? (
          <Button kind="plain" className={`${text} stage-message-opens`} onClick={() => onOpen(step)}>
            {step.text}
            <span className="stage-message-open">{texts.playback.open}</span>
          </Button>
        ) : (
          <div className={text}>{step.text}</div>
        )}
      </div>
    </li>
  );
}
