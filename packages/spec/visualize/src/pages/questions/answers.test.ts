import { describe, expect, it } from "vite-plus/test";
import { examples } from "../operate/examples";
import { nodeExamples } from "../operate/node/node-run";
import { ruleById } from "../rules/model";
import { rulesOf } from "./answer";
import { answers } from "./answers";
import { linesOf } from "./rule-lines";
import { questionOf, questions } from "./scenes";

describe("answers", () => {
  it("入口に並ぶ疑問と 1 対 1 で対応する", () => {
    // WHEN
    const answered = Object.keys(answers);

    // THEN
    expect(answered.toSorted()).toEqual(questions.map(({ id }) => id).toSorted());
  });

  it.each(Object.entries(answers))("%s の名指す規則は、すべてモデルにある", (_, answer) => {
    // WHEN
    const missing = rulesOf(answer).filter((id) => !ruleById.has(id));

    // THEN
    expect(missing).toEqual([]);
  });

  it.each(Object.entries(answers))("%s の名指す規則の一部は、その規則にある", (_, answer) => {
    // GIVEN
    const parts = answer.cases.flatMap(({ details }) => details).filter(({ part }) => part !== undefined);

    // WHEN
    const missing = parts.filter(({ rule, part }) => linesOf(ruleById.get(rule)!, part).length === 0);

    // THEN
    expect(missing).toEqual([]);
  });

  it.each(Object.entries(answers))("%s のリンク先の例と疑問は、すべてある", (_, { cases }) => {
    // GIVEN
    const titles = [...examples, ...nodeExamples].map(({ title }) => title);

    // WHEN
    const missing = cases.filter(
      ({ simulation, next }) =>
        (simulation !== undefined && !titles.includes(simulation)) ||
        (next !== undefined && questionOf(next) === undefined),
    );

    // THEN
    expect(missing).toEqual([]);
  });
});
