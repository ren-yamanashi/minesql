import { href, hrefWith, useRoute } from "../../route/route";
import type { Answer, Case } from "./answer";
import { btreeRules, type RuleSource, RuleText } from "./rule-text";
import { type Question, questionOf } from "./scenes";
import "./cases.css";

/** What the answers of a module name: its rules, its questions, and the pages of the questions and of the simulation. */
export type Places = {
  rules: RuleSource;
  questionOf: (id: string | null) => Question | undefined;
  questions: string;
  simulation: string;
};

const btreePlaces: Places = { rules: btreeRules, questionOf, questions: "questions", simulation: "operate" };

function Details({ chosen: { when, details, simulation, next }, places }: { chosen: Case; places: Places }) {
  const nextQuestion = next === undefined ? undefined : places.questionOf(next);
  return (
    <section>
      <h2>「{when}」の場合の、細かい決まり</h2>
      <div className="cases-details">
        {details.map(({ rule, part, figure }) => (
          <div key={`${rule} ${part}`}>
            <RuleText id={rule} part={part} rules={places.rules} />
            {figure}
          </div>
        ))}
      </div>
      <div className="cases-links">
        {simulation !== undefined && (
          <a href={href(places.simulation, { example: simulation })}>シミュレーションで動かす</a>
        )}
        {nextQuestion !== undefined && <a href={href(places.questions, { q: nextQuestion.id })}>{nextQuestion.text}</a>}
      </div>
    </section>
  );
}

type Props = { answer: Answer; places?: Places };

/** The question that parts the cases, with what happens in each of them side by side. */
export function Cases({ answer: { lead, ask, cases, common }, places = btreePlaces }: Props) {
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
        <Details chosen={chosen} places={places} />
      )}
      {common.length > 0 && (
        <section>
          <h2>どの場合にも当てはまる決まり</h2>
          {common.map((id) => (
            <RuleText key={id} id={id} rules={places.rules} />
          ))}
        </section>
      )}
    </>
  );
}
