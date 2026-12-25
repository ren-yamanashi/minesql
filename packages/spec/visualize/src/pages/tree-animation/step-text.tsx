import { itemHref } from "../../item/item-href";
import type { TreeStep } from "./example";
import { flowOf, pathOf, ruleText } from "./flow-path";

type Props = { steps: readonly TreeStep[]; index: number };

/** The last sentence of the flow a change stands for, which is the one that names the change. */
export function StepHeading({ steps, index }: Props) {
  const path = pathOf(steps, index);
  const { text, answer } = path[path.length - 1];
  return (
    <>
      {text}
      {answer !== undefined && <span className="tree-animation-answer">{answer}</span>}
    </>
  );
}

/** What the current step adds to its heading: the steps passed before it, the rules and the notes. */
export function StepDetail({ steps, index }: Props) {
  const step = steps[index];
  const passed = pathOf(steps, index).slice(0, -1);
  return (
    <div className="tree-animation-detail">
      {passed.length > 0 && (
        <div>
          <h4>この前に通る段 (木は変わらない)</h4>
          <ol>
            {passed.map(({ id, text, answer }) => (
              <li key={id}>
                {text}
                {answer !== undefined && <span className="tree-animation-answer">{answer}</span>}
              </li>
            ))}
          </ol>
        </div>
      )}
      {step.rules !== undefined && (
        <div>
          <h4>当てはまる規則</h4>
          <ul>
            {step.rules.map((ref) => (
              <li key={`${ref.rule} ${ref.part}`}>
                <a href={itemHref(`rules.${ref.rule}`, ref.part)}>{ruleText(ref)}</a>
              </li>
            ))}
          </ul>
        </div>
      )}
      {step.note !== undefined && <p>{step.note}</p>}
      <StepGap gap={step.gap} />
    </div>
  );
}

export function StepGap({ gap }: { gap?: string }) {
  if (gap === undefined) return null;
  return (
    <p className="tree-animation-gap">
      <strong>流れの図に無い進み方</strong>
      {gap}
    </p>
  );
}

/** `current` is the change of the tree on the screen, whose step the link opens when it is of the flow. */
export function FlowLink({ flow, current }: { flow: string; current?: TreeStep }) {
  const part = current?.flow === flow ? `steps.${current.step}` : undefined;
  return <a href={itemHref(`flows.${flow}`, part)}>流れの図「{flowOf(flow).name}」を見る</a>;
}
