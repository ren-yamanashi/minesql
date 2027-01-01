import { useRoute } from "../../route/route";
import { QuestionPage } from "../questions/question-page";
import { answers } from "./answers";
import { meta } from "./meta";
import { placesOf } from "./places";
import { scenes } from "./scenes";

export default function DdlQuestionsPage() {
  return (
    <QuestionPage
      title={meta.question}
      scenes={scenes}
      answers={answers}
      places={placesOf(useRoute().params.get("q"))}
    />
  );
}
