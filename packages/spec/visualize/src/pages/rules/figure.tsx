import { FormulaFigure, Terms } from "./formula-figure";
import { limitsOf, rangesOf, type Limit, type Range } from "./ranges";
import { toList, type Invariant, type OrderedTrial, type Reaction, type Result, type Rule } from "./model";
import { DecisionFigure, LookupFigure } from "./tables";

export function Outcome({ result }: { result: Result }) {
  const items = toList(result);
  if (items.length === 1) return <span>{items[0]}</span>;
  return (
    <ol className="rules-outcome">
      {items.map((item) => (
        <li key={item}>{item}</li>
      ))}
    </ol>
  );
}

function ReactionFigure({ rule }: { rule: Reaction }) {
  return (
    <div className="rules-flow">
      <div className="rules-box">
        <span className="rules-box-label">いつ</span>
        {rule.on}
      </div>
      {rule.when !== undefined && (
        <>
          <span className="rules-join">かつ</span>
          <div className="rules-box">
            <span className="rules-box-label">条件</span>
            {rule.when}
          </div>
        </>
      )}
      <span className="rules-arrow" role="img" aria-label="ならば" />
      <div className="rules-box rules-box-result">
        <span className="rules-box-label">起きること</span>
        <Outcome result={rule.then} />
      </div>
    </div>
  );
}

const percent = (value: number): string => `${value}%`;

function RangeChart({ ranges }: { ranges: Range[] }) {
  const top = Math.max(...ranges.map((range) => range.max));
  return (
    <div className="rules-ranges" role="img" aria-label="範囲の比較">
      {ranges.map((range) => (
        <div key={range.label} className="rules-range">
          <span>{range.label}</span>
          <span className="rules-range-track">
            <span
              className="rules-range-bar"
              style={{
                left: percent(((range.min - 1) / top) * 100),
                width: percent(((range.max - range.min + 1) / top) * 100),
              }}
            />
          </span>
          <span>
            {range.min === range.max ? range.min : `${range.min}〜${range.max}`} {range.unit}
          </span>
        </div>
      ))}
    </div>
  );
}

const limitNames: Record<Limit["side"], string> = { min: "下限", max: "上限" };

function Limits({ limits }: { limits: Limit[] }) {
  return (
    <dl className="rules-limits">
      {limits.map((limit) => (
        <div key={`${limit.label} ${limit.side}`}>
          <dt>{limit.label === undefined ? limitNames[limit.side] : `${limit.label}の${limitNames[limit.side]}`}</dt>
          <dd>
            {limit.value} {limit.unit}
          </dd>
        </div>
      ))}
    </dl>
  );
}

function InvariantFigure({ rule }: { rule: Invariant }) {
  const ranges = rangesOf(rule);
  const limits = limitsOf(rule);
  return (
    <div className="rules-invariant">
      <p className="rules-statement">
        <span className="rules-box-label">{rule.on === undefined ? "常に" : `${rule.on}で常に`}</span>
        {rule.statement}
      </p>
      {rule.sequence !== undefined && (
        <ol className="rules-sequence" aria-label="順序">
          {rule.sequence.map((item) => (
            <li key={item}>{item}</li>
          ))}
        </ol>
      )}
      {rule.terms !== undefined && <Terms terms={rule.terms} />}
      {rule.exceptions?.map((exception) => (
        <p key={exception.when} className="rules-exception">
          <span className="rules-box-label">例外</span>
          <strong>{exception.when}</strong>
          <span className="rules-arrow" role="img" aria-label="ならば" />
          {exception.statement}
        </p>
      ))}
      {ranges.length > 1 && <RangeChart ranges={ranges} />}
      {limits.length > 0 && <Limits limits={limits} />}
    </div>
  );
}

function OrderedFigure({ rule }: { rule: OrderedTrial }) {
  return (
    <div>
      {rule.on !== undefined && <p className="rules-figure-title">{rule.on}</p>}
      <p className="rules-hint">上から順に確かめ、最初に当てはまったものを採る</p>
      <ol className="rules-trial">
        {rule.cases.map((item, index) => (
          <li key={item.when}>
            <span className="rules-trial-order">{index + 1}</span>
            <span>{item.when}</span>
            <span className="rules-arrow" role="img" aria-label="ならば" />
            <Outcome result={item.then} />
          </li>
        ))}
        <li className="rules-trial-otherwise">
          <span className="rules-trial-order">他</span>
          <span>どれにも当てはまらない</span>
          <span className="rules-arrow" role="img" aria-label="ならば" />
          <Outcome result={rule.otherwise} />
        </li>
      </ol>
    </div>
  );
}

export function Figure({ rule }: { rule: Rule }) {
  switch (rule.shape) {
    case "reaction":
      return <ReactionFigure rule={rule} />;
    case "invariant":
      return <InvariantFigure rule={rule} />;
    case "ordered-trial":
      return <OrderedFigure rule={rule} />;
    case "decision-table":
      return <DecisionFigure rule={rule} />;
    case "formula":
      return <FormulaFigure rule={rule} />;
    case "lookup":
      return <LookupFigure rule={rule} />;
  }
}
