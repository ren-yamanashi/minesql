import { flowHref } from "../../../item/item-href";
import { quantityText } from "../items";
import { movesOf } from "../moves";
import { itemsUsedBy, rulesAbout, rulesNamedBy } from "../related";
import { useSelection } from "../selection";
import { model, stepText, type Latch, type Reason, type Step } from "../types";
import { ItemList, RuleList, Section, TextList } from "./parts";

const latchActions = { acquire: "取る", release: "解放する", hold: "持ち続ける" };
const modes = { optimistic: "楽観モード", pessimistic: "悲観モード" };
const reasonKinds = { because: "理由", purpose: "目的", use: "用途", consequence: "帰結" };

function latchText({ on, mode, orStronger, action, at, until }: Latch): string {
  const strength = mode === undefined ? "" : ` ${mode}${orStronger ? " 以上" : ""} で`;
  const span = [at && `時点: ${at}`, until && `期間: ${until}`].filter(Boolean).join("、");
  return `${on}を${strength}${latchActions[action]}${span === "" ? "" : ` (${span})`}`;
}

const reasonText = ({ kind, when, text }: Reason): string =>
  `${reasonKinds[kind]}: ${when === undefined ? "" : `${when}のとき、`}${text}`;

function Facts({ step }: { step: Step }) {
  const facts = [
    ["主体", step.actor],
    ["相手", step.recipient],
    ["モード", step.mode && modes[step.mode]],
    ["時点", step.phase],
  ].filter(([, value]) => value !== undefined);
  if (facts.length === 0) return null;
  return (
    <dl className="flows-facts">
      {facts.map(([name, value]) => (
        <div key={name}>
          <dt>{name}</dt>
          <dd>{value}</dd>
        </div>
      ))}
    </dl>
  );
}

function StepButton({ flowId, id }: { flowId: string; id: string }) {
  const { select } = useSelection();
  const { steps } = model.flows[flowId];
  return (
    <button type="button" className="flows-step-button" onClick={() => select(id)}>
      <span className="flows-number">{Object.keys(steps).indexOf(id) + 1}</span>
      {stepText(steps[id])}
    </button>
  );
}

function Exits({ flowId, step }: { flowId: string; step: Step }) {
  const exits =
    step.kind === "decision"
      ? [
          { label: "はい", to: step.yes },
          { label: "いいえ", to: step.no },
        ]
      : [{ label: "次", to: step.next }];
  return (
    <Section title={step.kind === "decision" ? "分かれた先" : "この次"}>
      <dl className="flows-exits">
        {exits.map(({ label, to }) => (
          <div key={label}>
            {step.kind === "decision" && <dt>{label}</dt>}
            <dd>
              {to !== undefined && <StepButton flowId={flowId} id={to} />}
              {to === undefined && (step.kind === "decision" ? "この流れには書かれていない" : "ここで終わる")}
            </dd>
          </div>
        ))}
      </dl>
    </Section>
  );
}

function OtherFlows({ flowId, step }: { flowId: string; step: string }) {
  const moves = movesOf(model).filter((move) => move.from === flowId && move.step === step);
  if (moves.length === 0) return null;
  return (
    <Section title="移れる流れ">
      {moves.map(({ to, toStep, kind }) => (
        <a key={`${kind}-${to}-${toStep}`} className={`flows-chip flows-chip-${kind}`} href={flowHref(to, toStep)}>
          <span className="flows-chip-kind">{kind === "detail" ? "詳しく" : "使う"}</span>
          <span className="flows-chip-name">
            {model.flows[to].name}
            {toStep !== undefined && `: ${stepText(model.flows[to].steps[toStep])}`}
          </span>
          <span aria-hidden>→</span>
        </a>
      ))}
    </Section>
  );
}

export function StepPanel({ flowId, stepId }: { flowId: string; stepId: string }) {
  const { select } = useSelection();
  const { steps } = model.flows[flowId];
  const step = steps[stepId];
  return (
    <>
      <header className="flows-panel-head">
        <span className="flows-muted">
          段 {Object.keys(steps).indexOf(stepId) + 1} / {Object.keys(steps).length} (
          {step.kind === "decision" ? "分岐" : "動作"})
        </span>
        <button type="button" className="flows-close" onClick={() => select(undefined)}>
          流れ全体の説明へ
        </button>
      </header>
      <h2>{stepText(step)}</h2>
      <Facts step={step} />
      <OtherFlows flowId={flowId} step={stepId} />
      <Exits flowId={flowId} step={step} />
      <TextList title="ラッチ" texts={(step.latches ?? []).map(latchText)} />
      <TextList title="数量" texts={(step.quantities ?? []).map(quantityText)} />
      <TextList title="理由と補足" texts={[...(step.reasons ?? []).map(reasonText), ...(step.notes ?? [])]} />
      {rulesAbout(model, flowId, stepId).map((group) => (
        <RuleList key={`${stepId}-${group.title}`} {...group} showsCases />
      ))}
      <RuleList
        key={`${stepId}-uses`}
        title="使う規則"
        rules={rulesNamedBy(model, "uses", flowId, stepId)}
        showsCases
      />
      <ItemList items={itemsUsedBy(model, flowId, stepId)} />
    </>
  );
}
