import { createElement, Fragment } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vite-plus/test";
import { ruleOf } from "../buffer-operate/model-text";
import { rulesOf } from "../questions/answer";
import { linesOf } from "../questions/rule-lines";
import { answers } from "./answers";
import { questionOf, questions } from "./scenes";

/** The rules that neither the overview nor the simulation shows, and this page is to show. */
const ASKED = [
  "size-from-config",
  "block-count",
  "page-table-size",
  "lru-config",
  "cleaner-config",
  "dblwr-config",
  "io-config",
  "dump-config",
  "mutex-order",
  "page-table-locks",
  "flush-order-window",
  "tail-near-oldest",
  "flush-latch-wait",
  "io-fixed",
  "wake-cleaner",
  "cleaner-wake",
  "open-direct",
  "sync-after-write",
  "sync-method",
  "async-io",
  "async-io-by-os",
  "io-threads",
  "modify-count-init",
  "modify-count-increment",
  "saved-position-valid",
  "no-online-dump",
  "no-page-count-target",
  "dblwr-always-on",
  "cleaner-threads",
  "dump-enabled",
];

describe("answers", () => {
  it("入口に並ぶ疑問と 1 対 1 で対応する", () => {
    // WHEN
    const answered = Object.keys(answers);

    // THEN
    expect(answered.toSorted()).toEqual(questions.map(({ id }) => id).toSorted());
  });

  it("このページに載せる規則は、すべてどれかの疑問に出る", () => {
    // GIVEN
    const named = new Set(Object.values(answers).flatMap(rulesOf));

    // WHEN
    const missing = ASKED.filter((id) => !named.has(id));

    // THEN
    expect(missing).toEqual([]);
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

  it.each(Object.entries(answers))("%s のリンク先の疑問は、すべてある", (_, { cases }) => {
    // WHEN
    const missing = cases.filter(({ next }) => next !== undefined && questionOf(next) === undefined);

    // THEN
    expect(missing).toEqual([]);
  });

  it.each(Object.entries(answers))("%s の図は、モデルから読む値がすべてあって描ける", (_, { cases }) => {
    // WHEN
    const drawn = cases.map(({ figure }) => renderToStaticMarkup(createElement(Fragment, null, figure)));

    // THEN
    expect(drawn.filter((markup) => markup === "")).toEqual([]);
  });
});
