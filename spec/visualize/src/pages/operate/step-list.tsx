import { useEffect, useRef } from "react";
import { branchesOf, headingOf, visitText } from "./frame-text";
import type { Flows } from "./model-text";
import type { Frame, Visit } from "./simulate/trace";
import "./step-list.css";

type ListedFrame = Pick<Frame, "path" | "text" | "isByOther"> & { level?: number };
type Props = { flows: Flows; frames: readonly ListedFrame[]; step: number; onSelect: (step: number) => void };

function Passed({ flows, visit }: { flows: Flows; visit: Visit }) {
  const branches = branchesOf(flows, visit);
  return (
    <li>
      {visitText(flows, visit)}
      {branches.length > 0 && (
        <ul className="operate-branches">
          {branches.map(({ answer, label, leadsTo, isTaken }) => (
            <li key={answer} className={isTaken ? "is-taken" : undefined}>
              <span className="operate-answer">{label}</span>
              {leadsTo}
            </li>
          ))}
        </ul>
      )}
    </li>
  );
}

function Detail({ flows, frame: { path, text } }: { flows: Flows; frame: ListedFrame }) {
  // A single step without a decision would repeat the heading
  const isPlain = path.length === 1 && text === undefined && path[0].answer === undefined;
  if (isPlain || path.length === 0) return null;
  return (
    <ol className="operate-detail">
      {path.map((visit) => (
        <Passed key={`${visit.flow} ${visit.step}`} flows={flows} visit={visit} />
      ))}
    </ol>
  );
}

/** All the steps of the operation, with the current one opened. */
export function StepList({ flows, frames, step, onSelect }: Props) {
  const list = useRef<HTMLOListElement>(null);
  const current = useRef<HTMLLIElement>(null);
  useEffect(() => {
    // scrollIntoView would scroll the page too
    if (list.current === null || current.current === null) return;
    list.current.scrollTop = current.current.offsetTop - list.current.clientHeight / 4;
  }, [frames, step]);
  return (
    <ol className="operate-steps" ref={list}>
      {frames.map((frame, at) => {
        const isCurrent = at === step;
        const isUpper = (frame.level ?? 0) > 0;
        return (
          <li
            key={at}
            ref={isCurrent ? current : undefined}
            className={isUpper ? "is-upper" : undefined}
            aria-current={isCurrent ? "step" : undefined}
          >
            <button type="button" onClick={() => onSelect(at)}>
              <span className="operate-number">{at + 1}</span>
              <span>
                {isUpper && <span className="operate-tag">親ブランチノード</span>}
                {frame.isByOther && <span className="operate-tag">別の操作</span>}
                {headingOf(flows, frame)}
              </span>
            </button>
            {isCurrent && <Detail flows={flows} frame={frame} />}
          </li>
        );
      })}
    </ol>
  );
}
