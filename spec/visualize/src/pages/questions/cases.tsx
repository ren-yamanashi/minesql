import { href, hrefWith, useRoute } from "../../route/route";
import type { Answer, Case } from "./answer";
import { RuleText } from "./rule-text";
import { questionOf } from "./scenes";
import "./cases.css";

function Details({ chosen: { when, details, simulation, next } }: { chosen: Case }) {
  const nextQuestion = next === undefined ? undefined : questionOf(next);
  return (
    <section>
      <h2>「{when}」の場合の、細かい決まり</h2>
      <div className="cases-details">
        {details.map(({ rule, part, figure }) => (
          <div key={`${rule} ${part}`}>
            <RuleText id={rule} part={part} />
            {figure}
          </div>
        ))}
      </div>
      <div className="cases-links">
        {simulation !== undefined && <a href={href("operate", { example: simulation })}>シミュレーションで動かす</a>}
        {nextQuestion !== undefined && <a href={href("questions", { q: nextQuestion.id })}>{nextQuestion.text}</a>}
      </div>
    </section>
  );
}

/** The question that parts the cases, with what happens in each of them side by side. */
export function Cases({ answer: { lead, ask, cases, common } }: { answer: Answer }) {
  const route = useRoute();
  const chosen = cases.find(({ id }) => id === route.params.get("case"));
  return (
    <>
      {lead}
      <p className="cases-ask">{ask}</p>
      <div className="cases" style={{ gridTemplateColumns: `repeat(${cases.length}, 1fr)` }}>
        {cases.map(({ id, when, then, figure, effect }) => (
          <a
            key={id}
            href={hrefWith(route, { case: chosen?.id === id ? undefined : id })}
            aria-current={chosen?.id === id ? "true" : undefined}
          >
            <span className="cases-when">{when}</span>
            <strong>{then}</strong>
            <div className="cases-figure">{figure}</div>
            <span className="cases-effect">{effect}</span>
          </a>
        ))}
      </div>
      {chosen === undefined ? (
        <p className="questions-hint">図を押すと、細かい決まりが出る</p>
      ) : (
        <Details chosen={chosen} />
      )}
      {common.length > 0 && (
        <section>
          <h2>どの場合にも当てはまる決まり</h2>
          {common.map((id) => (
            <RuleText key={id} id={id} />
          ))}
        </section>
      )}
    </>
  );
}
