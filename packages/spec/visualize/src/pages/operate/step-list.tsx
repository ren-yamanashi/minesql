import { useEffect, useRef } from "react";
import { branchesOf, headingOf, visitText } from "./frame-text";
import type { Frame, Visit } from "./simulate/trace";
import "./step-list.css";

type ListedFrame = Pick<Frame, "level" | "path" | "text" | "isByOther">;
type Props = { frames: readonly ListedFrame[]; step: number; onSelect: (step: number) => void };

function Passed({ visit }: { visit: Visit }) {
  const branches = branchesOf(visit);
  return (
    <li>
      {visitText(visit)}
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

function Detail({ frame: { path, text } }: { frame: ListedFrame }) {
  // A single step without a decision would repeat the heading
  const isPlain = path.length === 1 && text === undefined && path[0].answer === undefined;
  if (isPlain || path.length === 0) return null;
  return (
    <ol className="operate-detail">
      {path.map((visit) => (
        <Passed key={visit.step} visit={visit} />
      ))}
    </ol>
  );
}

/** All the steps of the operation, with the current one opened. */
export function StepList({ frames, step, onSelect }: Props) {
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
        return (
          <li
            key={at}
            ref={isCurrent ? current : undefined}
            className={frame.level > 0 ? "is-upper" : undefined}
            aria-current={isCurrent ? "step" : undefined}
          >
            <button type="button" onClick={() => onSelect(at)}>
              <span className="operate-number">{at + 1}</span>
              <span>
                {frame.level > 0 && <span className="operate-tag">親ブランチノード</span>}
                {frame.isByOther && <span className="operate-tag">別の操作</span>}
                {headingOf(frame)}
              </span>
            </button>
            {isCurrent && <Detail frame={frame} />}
          </li>
        );
      })}
    </ol>
  );
}
