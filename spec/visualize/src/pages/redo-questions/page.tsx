import { QuestionPage } from "../questions/question-page";
import { answers } from "./answers";
import { meta } from "./meta";
import { places } from "./places";
import { scenes } from "./scenes";

export default function RedoQuestionsPage() {
  return <QuestionPage title={meta.question} scenes={scenes} answers={answers} places={places} />;
}
