import { useEffect, useMemo } from "react";
import { useRoute } from "../../route/route";
import { useVariant } from "../../variant/variant";
import { changesOf } from "./changes";
import type { TreeExample, TreeStep } from "./example";
import { layout } from "./layout";
import { stepOf, useMovingScene, usePlayback } from "./playback";
import { StepList } from "./step-list";
import { FlowLink, StepDetail, StepGap, StepHeading } from "./step-text";
import { treesOf } from "./tree";
import { type MarkStyle, TreeView } from "./tree-view";
import { SPEEDS } from "./variants";

type Props = { example: TreeExample; markStyle: MarkStyle };

/** The trees of an example with their places and with what each step changed. */
export function useDrawing(example: TreeExample) {
  return useMemo(() => {
    const trees = treesOf(example.initial, example.steps);
    const changes = example.steps.map((step, index) => changesOf(trees[index], trees[index + 1], step.ops));
    return { trees, changes, ...layout(trees) };
  }, [example]);
}

export function Player({ example, markStyle, textPlace }: Props & { textPlace: "side" | "below" }) {
  const route = useRoute();
  const { trees, changes, frame, scenes } = useDrawing(example);
  const { steps } = example;
  const step = stepOf(route, steps.length);
  const speed = Number(useVariant(SPEEDS, "speed"));
  const { playing, toggle, go } = usePlayback(route, step, steps.length, speed);
  const scene = useMovingScene(scenes[step]);
  const changed = changes[step - 1]?.sentences ?? [];

  useEffect(() => {
    const onKey = (event: KeyboardEvent) => {
      if (event.key === "ArrowRight") go(step + 1);
      if (event.key === "ArrowLeft") go(step - 1);
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  });

  return (
    <div className={`tree-animation-player is-${textPlace}`}>
      <div className="tree-animation-stage">
        <div className="tree-animation-controls">
          <button type="button" onClick={() => go(step - 1)} disabled={step === 0}>
            前の段
          </button>
          <button type="button" className="is-main" onClick={toggle}>
            {playing ? "止める" : "再生"}
          </button>
          <button type="button" onClick={() => go(step + 1)} disabled={step === steps.length}>
            次の段
          </button>
          <span>
            {step} / {steps.length} 段目
          </span>
          <span className={`tree-animation-changed${changed.length > 0 ? " is-changed-text" : ""}`} aria-live="polite">
            <strong>木の変化</strong>
            {step === 0 ? "最初の木" : changed.length === 0 ? "変わらない" : changed.join("。")}
          </span>
        </div>
        <TreeView
          tree={trees[step]}
          scene={scene}
          settled={scenes[step]}
          frame={frame}
          title={`${example.title}: ${step} 段目の木`}
          markStyle={markStyle}
          changes={changes[step - 1]}
          step={steps[step - 1]}
        />
      </div>
      {textPlace === "side" && <StepList steps={steps} step={step} onSelect={go} />}
      {textPlace === "below" && (
        <section className="tree-animation-caption">
          <h3>{step === 0 ? "最初の木" : <StepHeading steps={steps} index={step - 1} />}</h3>
          {step > 0 && <StepDetail steps={steps} index={step - 1} />}
          <FlowLink flow={steps[Math.max(step - 1, 0)].flow} current={steps[step - 1]} />
        </section>
      )}
    </div>
  );
}

function StepSummary({ step, sentences }: { step: TreeStep; sentences: string[] }) {
  return (
    <>
      <p className={sentences.length > 0 ? "is-changed-text" : undefined}>{sentences.join("。") || "木は変わらない"}</p>
      {step.note !== undefined && <p>{step.note}</p>}
      <StepGap gap={step.gap} />
    </>
  );
}

/** Every step as a still picture, as a book would print them. */
export function Strip({ example, markStyle }: Props) {
  const { trees, changes, frame, scenes } = useDrawing(example);
  return (
    <ol className="tree-animation-strip">
      {trees.map((tree, index) => (
        <li key={index}>
          <h3>
            <span className="tree-animation-number">{index}</span>
            {index === 0 ? "最初の木" : <StepHeading steps={example.steps} index={index - 1} />}
          </h3>
          {index === 0 ? (
            <p>{example.summary}</p>
          ) : (
            <StepSummary step={example.steps[index - 1]} sentences={changes[index - 1].sentences} />
          )}
          <TreeView
            tree={tree}
            scene={scenes[index]}
            settled={scenes[index]}
            frame={frame}
            title={`${example.title}: ${index} 段目の木`}
            markStyle={markStyle}
            changes={changes[index - 1]}
            step={example.steps[index - 1]}
          />
        </li>
      ))}
    </ol>
  );
}
