import { href, useRoute } from "../../route/route";
import type { Answer } from "./answer";
import { Cases, type Places } from "./cases";
import type { Scene } from "./scenes";
import "./questions.css";

type ScenesProps = { scenes: readonly Scene[]; page: string };

function Scenes({ scenes, page }: ScenesProps) {
  return (
    <div className="questions-scenes">
      {scenes.map(({ title, questions }) => (
        <section key={title}>
          <h2>{title}</h2>
          <ul>
            {questions.map(({ text, id }) => (
              <li key={id}>
                <a href={href(page, { q: id })}>{text}</a>
              </li>
            ))}
          </ul>
        </section>
      ))}
    </div>
  );
}

type Props = { title: string; scenes: readonly Scene[]; answers: Readonly<Record<string, Answer>>; places: Places };

/** The questions of a module by scene, or the answer to the one that the address asks. */
export function QuestionPage({ title, scenes, answers, places }: Props) {
  const question = places.questionOf(useRoute().params.get("q"));
  return (
    <div className="questions">
      {question === undefined ? (
        <>
          <h1>{title}</h1>
          <Scenes scenes={scenes} page={places.questions} />
        </>
      ) : (
        <>
          <a href={href(places.questions)}>← ほかの疑問</a>
          <h1>{question.text}</h1>
          <Cases answer={answers[question.id]} places={places} />
        </>
      )}
    </div>
  );
}
