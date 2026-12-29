import type { ReactNode } from "react";
import { btreeModel } from "../../model/model";
import { Outcome } from "./figure";
import { toList, type Example, type ExampleStep, type Quantity, type Reason, type Rule } from "./model";
import { partLabel } from "./parts";
import { refKindName, refinedBy, refinersOf, sourceHref, usedBy, usersOf, type Reference } from "./references";
import { latchText } from "./latch";

const operators: Record<string, string> = { "!=": "≠", ">=": "≥", "<=": "≤", "~": "≈", "-": "−", "*": "×", "/": "÷" };
const reasonKinds: Record<string, string> = { because: "理由", purpose: "目的", use: "用途", consequence: "帰結" };

function Part({ part }: { part?: string }) {
  if (part === undefined) return null;
  return <span className="rules-part">{partLabel(part) ?? part}</span>;
}

function Field({ label, children }: { label: string; children: ReactNode }) {
  return (
    <div className="rules-field">
      <dt>{label}</dt>
      <dd>{children}</dd>
    </div>
  );
}

function Quantities({ quantities }: { quantities: Quantity[] }) {
  return (
    <ul className="rules-quantities">
      {quantities.map((quantity) => (
        <li key={`${quantity.part} ${quantity.subject} ${quantity.op} ${quantity.value}`}>
          {quantity.subject}{" "}
          <strong>
            {operators[quantity.op] ?? quantity.op} {quantity.value} {quantity.unit}
          </strong>
          {quantity.given !== undefined && <span className="rules-muted"> ({quantity.given})</span>}
          <Part part={quantity.part} />
        </li>
      ))}
    </ul>
  );
}

function Reasons({ reasons }: { reasons: Reason[] }) {
  return (
    <ul className="rules-plain">
      {reasons.map((reason) => (
        <li key={`${reason.part} ${reason.text}`}>
          <span className="rules-kind">{reasonKinds[reason.kind]}</span>
          {reason.text}
          {reason.when !== undefined && <span className="rules-muted"> (条件: {reason.when})</span>}
          <Part part={reason.part} />
        </li>
      ))}
    </ul>
  );
}

function Step({ step }: { step: ExampleStep }) {
  if (typeof step === "string") return <span>{step}</span>;
  const calculation = [step.expression, step.equals].filter((side) => side !== undefined).join(" = ");
  return (
    <span>
      {step.subject !== undefined && `${step.subject}: `}
      <span className="rules-calculation">{calculation}</span>
      {step.concludes !== undefined && ` → ${step.concludes}`}
    </span>
  );
}

function ExampleBox({ example }: { example: Example }) {
  return (
    <div className="rules-example">
      <p>
        {example.title !== undefined && <strong>{example.title}: </strong>}
        {example.given}
        <Part part={example.part} />
      </p>
      {example.steps !== undefined && (
        <ol>
          {example.steps.map((step, index) => (
            <li key={index}>
              <Step step={step} />
            </li>
          ))}
        </ol>
      )}
      <div className="rules-example-result">
        <span className="rules-box-label">結果</span>
        <Outcome result={example.result} />
      </div>
      {example.reasons !== undefined && <Reasons reasons={example.reasons} />}
    </div>
  );
}

function References({ references }: { references: Reference[] }) {
  const kinds = [...new Set(references.map((reference) => reference.kind))];
  return (
    <ul className="rules-plain">
      {kinds.map((kind) => (
        <li key={kind} className="rules-references">
          <span className="rules-kind">{kind}</span>
          <div>
            {references
              .filter((reference) => reference.kind === kind)
              .map(({ title, href, note }) => (
                <span key={`${title} ${note}`}>
                  {href === undefined ? title : <a href={href}>{title}</a>}
                  {note !== undefined && <span className="rules-part">{note}</span>}
                </span>
              ))}
          </div>
        </li>
      ))}
    </ul>
  );
}

function Sources({ rule }: { rule: Rule }) {
  return toList(rule.source).map((source) => (
    <div key={source.section}>
      {source.lines.map((line) => (
        <a key={line} className="rules-line" href={sourceHref(line)} target="_blank" rel="noreferrer">
          {btreeModel.module.file.split("/").at(-1)} {line} 行
        </a>
      ))}
      <span className="rules-muted">節「{source.section}」</span>
    </div>
  ));
}

/** Everything the model says about a rule other than what its figure draws. */
export function Annotations({ rule }: { rule: Rule }) {
  const rowExamples = rule.shape === "lookup" ? rule.rows.flatMap(({ key, examples }) => ({ key, examples })) : [];
  const examples: Example[] = [
    ...(rule.examples ?? []),
    ...rowExamples.flatMap(({ key, examples }) =>
      (examples ?? []).map((example) => ({ ...example, part: `rows.${key.join("、")}` })),
    ),
  ];
  const refined = refinedBy(rule);
  const refiners = refinersOf(rule);
  const used = usedBy(rule);
  const users = usersOf(rule);
  return (
    <dl className="rules-annotations">
      {rule.actor !== undefined && <Field label="行うもの">{rule.actor}</Field>}
      {rule.recipient !== undefined && <Field label="受け取るもの">{rule.recipient}</Field>}
      {rule.reasons !== undefined && (
        <Field label="理由など">
          <Reasons reasons={rule.reasons} />
        </Field>
      )}
      {rule.quantities !== undefined && (
        <Field label="数量">
          <Quantities quantities={rule.quantities} />
        </Field>
      )}
      {rule.latches !== undefined && (
        <Field label="ラッチの操作">
          <ul className="rules-plain">
            {rule.latches.map((latch, index) => (
              <li key={index}>
                {latchText(latch)}
                <Part part={latch.part} />
              </li>
            ))}
          </ul>
        </Field>
      )}
      {rule.notes !== undefined && <Field label="注記">{rule.notes.join("、")}</Field>}
      {examples.length > 0 && (
        <Field label="例">
          <div className="rules-examples">
            {examples.map((example, index) => (
              <ExampleBox key={index} example={example} />
            ))}
          </div>
        </Field>
      )}
      {refined.length > 0 && (
        <Field label="もとになる項目">
          <References references={refined} />
        </Field>
      )}
      {refiners.length > 0 && (
        <Field label="この規則を詳しくする項目">
          <References references={refiners} />
        </Field>
      )}
      {used.length > 0 && (
        <Field label="この規則が使う項目">
          <References references={used} />
        </Field>
      )}
      {users.length > 0 && (
        <Field label="この規則を使う項目">
          <References references={users} />
        </Field>
      )}
      <Field label="仕様書">
        <Sources rule={rule} />
        {rule.refs?.map((ref) => (
          <div key={`${ref.kind} ${ref.target}`}>{`参照 (${refKindName(ref.kind)}): ${ref.target}`}</div>
        ))}
      </Field>
    </dl>
  );
}
