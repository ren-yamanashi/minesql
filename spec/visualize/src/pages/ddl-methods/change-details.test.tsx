import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vite-plus/test";
import { inModule, DDL } from "../../model/model";
import { ChangeDetails } from "./change-details";
import { changes } from "./changes";

describe("ChangeDetails", () => {
  it.each(changes)("$id の規則をすべて出し、MySQL との違いを両方の側について出す", (change) => {
    // GIVEN
    const { exceptionRules, rules, mysql } = change;

    // WHEN
    const markup = renderToStaticMarkup(<ChangeDetails change={change} />);

    // THEN
    for (const { rule } of [...exceptionRules, ...rules]) {
      expect(markup).toContain(`${encodeURIComponent(inModule(DDL, `rules.${rule}`))}"`);
    }
    for (const one of mysql?.differences ?? []) {
      expect(markup).toContain(one.mysql);
      expect(markup).toContain(one.minesql);
    }
  });

  it.each(changes)("$id の絵は、モデルの表の行にある変更だけに出し、作るものか解放するものを書く", (change) => {
    // WHEN
    const markup = renderToStaticMarkup(<ChangeDetails change={change} />);

    // THEN
    expect(markup.includes("<svg")).toBe(change.row !== undefined);
    expect(markup).toContain(change.made ?? change.freed ?? "");
  });
});
