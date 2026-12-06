import { type CSSProperties, type ReactNode, useLayoutEffect, useRef, useState } from "react";
import type { PageMessage, PageSequence } from "../../site/sequences.ts";
import { StageRows } from "./stage-rows.tsx";
import type { Visit } from "./walk.ts";

interface StageProps {
  sequence: PageSequence;
  /** The visits the walk has shown, the last one the visit the stage is at. */
  shown: Visit[];
  /** The visits of the walk with the choices made so far, up to the next choice to make. */
  path: Visit[];
  /** No choice is left to make. */
  complete: boolean;
  /** The message of the visit moves in (a step forward) or is put in place (a step back). */
  flies: boolean;
  states: Map<string, string>;
  onOpen: (message: PageMessage) => void;
  /** What stays in view above the participants while the reader follows a long stage down (the controls). */
  head?: ReactNode;
}

/**
 * The participants side by side, and under them every message and note of the diagram in the order written: faded
 * until the walk reaches it, then kept, the one of the visit the stage is at drawn strong.
 */
export function Stage({ sequence, shown, path, complete, flies, states, onOpen, head }: StageProps) {
  const stage = useRef<HTMLDivElement>(null);
  const [width, setWidth] = useState(0);
  useLayoutEffect(() => {
    const element = stage.current;
    if (!element) return;
    const observer = new ResizeObserver(([entry]) => setWidth(entry?.contentRect.width ?? 0));
    observer.observe(element);
    return () => observer.disconnect();
  }, []);

  const ids = sequence.participants.map((participant) => participant.id);
  const column = width / Math.max(ids.length, 1);
  const step = shown.at(-1)?.step;
  const from = step?.kind === "message" ? step.from : undefined;
  const to = step?.kind === "message" ? step.to : undefined;
  const noted = step?.kind === "note" ? step.over : [];
  return (
    <div className="stage" ref={stage}>
      <div className="stage-head">
        {head}
        <div className={`stage-cast ${sequence.boxes.length > 0 ? "stage-cast-boxed" : ""}`}>
          {sequence.boxes.map((box) => {
            const indexes = box.participants.map((id) => ids.indexOf(id)).filter((index) => index >= 0);
            const first = Math.min(...indexes);
            const span = Math.max(...indexes) - first + 1;
            const style = { left: `${(first / ids.length) * 100}%`, width: `${(span / ids.length) * 100}%` };
            return (
              <div className="stage-box" style={style} key={box.participants.join(" ")}>
                <span className="stage-box-name">{box.name}</span>
              </div>
            );
          })}
          <div className="stage-cards" style={{ "--cards": ids.length } as CSSProperties}>
            {sequence.participants.map((participant) => {
              const roles = [
                ...(participant.id === from ? ["stage-card-from"] : []),
                ...(participant.id === to ? ["stage-card-to"] : []),
                ...(noted.includes(participant.id) ? ["stage-card-noted"] : []),
              ];
              const state = states.get(participant.id);
              return (
                <div className={["stage-card", ...roles].join(" ")} key={participant.id}>
                  <span className="stage-card-name">{participant.name}</span>
                  {state !== undefined && <span className="stage-badge">{state}</span>}
                </div>
              );
            })}
          </div>
        </div>
      </div>
      {width > 0 && (
        <StageRows
          nodes={sequence.nodes}
          shown={shown}
          path={path}
          complete={complete}
          centerOf={(id) => (ids.indexOf(id) + 0.5) * column}
          width={width}
          column={column}
          flies={flies}
          onOpen={onOpen}
        />
      )}
    </div>
  );
}
