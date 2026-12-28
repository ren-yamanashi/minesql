import { type ReactNode, useState } from "react";
import { headingOf } from "./frame-text";
import type { Flows } from "./model-text";
import type { Frame } from "./simulate/trace";
import { StepList } from "./step-list";

type PlayedFrame = Pick<Frame, "path" | "text" | "note" | "isByOther"> & { level?: number };
type Played<State, F> = { before: State; title: string; frames: F[] };

/** The operation on show and the step the reader is at. It lives in the page, so that a tab keeps it. */
export function usePlayer<State, F extends PlayedFrame>(first: State, open: () => Played<State, F> | undefined) {
  const [played, setPlayed] = useState<Played<State, F>>(() => open() ?? { before: first, title: "", frames: [] });
  const [step, setStep] = useState(0);
  const last = played.frames.length - 1;
  return {
    ...played,
    step,
    frame: played.frames[step] as F | undefined,
    go: (next: number) => setStep(Math.min(Math.max(next, 0), last)),
    play: (before: State, title: string, frames: F[]) => {
      setPlayed({ before, title, frames });
      setStep(0);
    },
  };
}

export type PlayerState<State, F extends PlayedFrame> = ReturnType<typeof usePlayer<State, F>>;

type Props = {
  /** The flows whose steps the frames name. */
  flows: Flows;
  player: { title: string; frames: readonly PlayedFrame[]; step: number; go: (step: number) => void };
  /** The picture, with what stands below it in the same frame. */
  children: ReactNode;
  explanations: ReactNode;
};

export function Player({ flows, player: { title, frames, step, go }, children, explanations }: Props) {
  const frame = frames[step];
  const last = frames.length - 1;
  return (
    <div className="operate-main">
      <div className="operate-left">
        <section className="operate-stage">
          <div className="operate-player">
            <button type="button" onClick={() => go(step - 1)} disabled={step <= 0}>
              前のステップ
            </button>
            <button type="button" className="is-main" onClick={() => go(step + 1)} disabled={step >= last}>
              次のステップ
            </button>
            {frame !== undefined && (
              <span>
                {title}: {step + 1} / {frames.length} ステップ目
              </span>
            )}
          </div>
          <div className="operate-caption" aria-live="polite">
            {frame === undefined ? (
              <p>上のボタンで操作すると、処理を 1 ステップずつ見られる</p>
            ) : (
              <>
                <h2>{headingOf(flows, frame)}</h2>
                <p>{frame.note}</p>
              </>
            )}
          </div>
          {children}
        </section>
        {explanations}
      </div>
      <aside>
        <h3>{title === "" ? "処理のステップ" : `${title}ときの処理`}</h3>
        {frames.length === 0 ? (
          <p className="operate-empty">操作すると、処理のステップと、判定で通らなかった分岐がここに並ぶ</p>
        ) : (
          <StepList flows={flows} frames={frames} step={step} onSelect={go} />
        )}
      </aside>
    </div>
  );
}
