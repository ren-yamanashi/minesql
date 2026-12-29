import { href, useRoute } from "../../route/route";
import { Cases } from "../questions/cases";
import { answers } from "./answers";
import { meta } from "./meta";
import { PAGE, places } from "./places";
import { questionOf, scenes } from "./scenes";
import "../questions/questions.css";

function Scenes() {
  return (
    <div className="questions-scenes">
      {scenes.map(({ title, questions }) => (
        <section key={title}>
          <h2>{title}</h2>
          <ul>
            {questions.map(({ text, id }) => (
              <li key={id}>
                <a href={href(PAGE, { q: id })}>{text}</a>
              </li>
            ))}
          </ul>
        </section>
      ))}
    </div>
  );
}

export default function BufferQuestionsPage() {
  const question = questionOf(useRoute().params.get("q"));
  return (
    <div className="questions">
      {question === undefined ? (
        <>
          <h1>{meta.question}</h1>
          <Scenes />
        </>
      ) : (
        <>
          <a href={href(PAGE)}>← ほかの疑問</a>
          <h1>{question.text}</h1>
          <Cases answer={answers[question.id]} places={places} />
        </>
      )}
    </div>
  );
}
