import { createElement, Fragment } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vite-plus/test";
import { examples as buildExamples } from "../ddl-build-operate/examples";
import { examples as inplaceExamples } from "../ddl-inplace-operate/examples";
import { rulesOf } from "../questions/answer";
import { linesOf } from "../questions/rule-lines";
import { answers } from "./answers";
import { places, placesOf } from "./places";
import { questions } from "./scenes";

const { ruleOf } = places.rules;

const examplesOf: Record<string, readonly { title: string }[]> = {
  "ddl-inplace-operate": inplaceExamples,
  "ddl-build-operate": buildExamples,
};

describe("answers", () => {
  it("入口に並ぶ疑問と 1 対 1 で対応する", () => {
    // WHEN
    const answered = Object.keys(answers);

    // THEN
    expect(answered.toSorted()).toEqual(questions.map(({ id }) => id).toSorted());
  });

  it.each(Object.entries(answers))("%s の名指す規則は、すべてモデルにある", (_, answer) => {
    // WHEN
    const missing = rulesOf(answer).filter((id) => ruleOf(id) === undefined);

    // THEN
    expect(missing).toEqual([]);
  });

  it.each(Object.entries(answers))("%s の名指す規則の一部は、その規則にある", (_, answer) => {
    // GIVEN
    const parts = answer.cases.flatMap(({ details }) => details).filter(({ part }) => part !== undefined);

    // WHEN
    const missing = parts.filter(({ rule, part }) => linesOf(ruleOf(rule)!, part).length === 0);

    // THEN
    expect(missing).toEqual([]);
  });

  it.each(Object.entries(answers))("%s のリンク先の例は、すべてシミュレーションにある", (id, { cases }) => {
    // GIVEN
    const titles = examplesOf[placesOf(id).simulation].map(({ title }) => title);

    // WHEN
    const missing = cases.filter(({ simulation }) => simulation !== undefined && !titles.includes(simulation));

    // THEN
    expect(missing).toEqual([]);
  });

  it.each(Object.entries(answers))("%s の図は、すべて描ける", (_, { cases }) => {
    // WHEN
    const drawn = cases.map(({ figure }) => renderToStaticMarkup(createElement(Fragment, null, figure)));

    // THEN
    expect(drawn.filter((markup) => markup === "")).toEqual([]);
  });
});
