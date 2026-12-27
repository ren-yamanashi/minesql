import { href, useRoute } from "../../route/route";
import { answers } from "./answers";
import { Cases } from "./cases";
import { Finder } from "./finder";
import { meta } from "./meta";
import { questionOf, scenes } from "./scenes";
import "./questions.css";

function Scenes() {
  return (
    <div className="questions-scenes">
      {scenes.map(({ title, questions }) => (
        <section key={title}>
          <h2>{title}</h2>
          <ul>
            {questions.map(({ text, id }) => (
              <li key={id}>
                <a href={href("questions", { q: id })}>{text}</a>
              </li>
            ))}
          </ul>
        </section>
      ))}
    </div>
  );
}

export default function QuestionsPage() {
  const question = questionOf(useRoute().params.get("q"));
  return (
    <div className="questions">
      {question === undefined ? (
        <>
          <h1>{meta.question}</h1>
          <Finder>
            <Scenes />
          </Finder>
        </>
      ) : (
        <>
          <a href={href("questions")}>← ほかの疑問</a>
          <h1>{question.text}</h1>
          <Cases answer={answers[question.id]} />
        </>
      )}
    </div>
  );
}
