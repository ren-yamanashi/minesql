import { useEffect, useRef } from "react";
import type { TreeStep } from "./example";
import { FlowLink, StepDetail, StepHeading } from "./step-text";

type Props = { steps: readonly TreeStep[]; step: number; onSelect: (step: number) => void };

const flowsOf = (steps: readonly TreeStep[]): string[] => [...new Set(steps.map((step) => step.flow))];

/** All the steps of the example, with the current one opened. */
export function StepList({ steps, step, onSelect }: Props) {
  const list = useRef<HTMLOListElement>(null);
  const current = useRef<HTMLLIElement>(null);
  useEffect(() => {
    // scrollIntoView would scroll the page too
    if (list.current === null || current.current === null) return;
    list.current.scrollTop = current.current.offsetTop - list.current.clientHeight / 3;
  }, [step]);
  return (
    <aside className="tree-animation-steps">
      <h3>流れの段</h3>
      <ol ref={list}>
        <li ref={step === 0 ? current : undefined} aria-current={step === 0 ? "step" : undefined}>
          <button type="button" onClick={() => onSelect(0)}>
            <span className="tree-animation-number">0</span>
            <span>最初の木</span>
          </button>
        </li>
        {steps.map((one, index) => {
          const isCurrent = step === index + 1;
          return (
            <li
              key={index}
              ref={isCurrent ? current : undefined}
              className={one.level > 0 ? "is-parent" : undefined}
              aria-current={isCurrent ? "step" : undefined}
            >
              {one.level > (steps[index - 1]?.level ?? 0) && (
                <p className="tree-animation-level">親を分割する (レベル {one.level} のノードで、同じ流れを行う)</p>
              )}
              <button type="button" onClick={() => onSelect(index + 1)}>
                <span className="tree-animation-number">{index + 1}</span>
                <span>
                  <StepHeading steps={steps} index={index} />
                </span>
              </button>
              {isCurrent && <StepDetail steps={steps} index={index} />}
            </li>
          );
        })}
      </ol>
      {flowsOf(steps).map((flow) => (
        <FlowLink key={flow} flow={flow} current={steps[step - 1]} />
      ))}
    </aside>
  );
}
