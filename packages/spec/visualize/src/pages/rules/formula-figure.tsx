import { itemHref } from "../../item/item-href";
import { fractionOf, piecesOf } from "./formula";
import { rules, type Formula, type FormulaTerm } from "./model";

const roundings = {
  floor: { open: "⌊", close: "⌋", text: "⌊ ⌋ は、小数を切り捨てる" },
  ceil: { open: "⌈", close: "⌉", text: "⌈ ⌉ は、小数を切り上げる" },
  round: { open: "[", close: "]", text: "[ ] は、小数を四捨五入する" },
};

export function Terms({ terms }: { terms: FormulaTerm[] }) {
  return (
    <dl className="rules-terms">
      {terms.map(({ term, meaning }) => (
        <div key={term}>
          <dt>{term}</dt>
          <dd>{meaning}</dd>
        </div>
      ))}
    </dl>
  );
}

function Expression({ text }: { text: string }) {
  return piecesOf(text, rules).map((piece, index) =>
    piece.rule === undefined ? (
      // The pieces are cut from a constant, so their positions never change
      <span key={index}>{piece.text}</span>
    ) : (
      <a key={index} href={itemHref(`rules.${piece.rule}`)} title="この値を決める式を開く">
        {piece.text}
      </a>
    ),
  );
}

export function FormulaFigure({ rule }: { rule: Formula }) {
  const fraction = fractionOf(rule.expression);
  const rounding = rule.rounding === undefined ? undefined : roundings[rule.rounding];
  return (
    <div>
      {rule.on !== undefined && <p className="rules-figure-title">{rule.on}</p>}
      <div className="rules-formula">
        <strong>{rule.name}</strong>
        <span>=</span>
        {rounding !== undefined && <span className="rules-bracket">{rounding.open}</span>}
        {fraction === undefined ? (
          <span>
            <Expression text={rule.expression} />
          </span>
        ) : (
          <span className="rules-fraction">
            <span>
              <Expression text={fraction.over} />
            </span>
            <span>
              <Expression text={fraction.under} />
            </span>
          </span>
        )}
        {rounding !== undefined && <span className="rules-bracket">{rounding.close}</span>}
      </div>
      {rounding !== undefined && <p className="rules-hint">{rounding.text}</p>}
      {rule.meaning !== undefined && (
        <p className="rules-hint">
          {rule.name} は、{rule.meaning}
        </p>
      )}
      {rule.terms !== undefined && <Terms terms={rule.terms} />}
    </div>
  );
}
