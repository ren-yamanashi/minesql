import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vite-plus/test";
import { places } from "../ddl-questions/places";
import { AutoIncrementValues, NUMBERED } from "./auto-increment-values";

const RULES = { INPLACE: "inplace-auto-increment", COPY: "copy-auto-increment" } as const;

describe("AutoIncrementValues", () => {
  it.each(NUMBERED)("開始値 $offset、増分 $increment の $method の値は、モデルの例と同じ", (numbered) => {
    // GIVEN
    const { offset, increment, method, values, counter } = numbered;
    const title = offset === 1 ? "開始値と増分が 1 のとき" : `開始値が ${offset}、増分が ${increment} のとき`;

    // WHEN
    const example = places.rules.ruleOf(RULES[method])?.examples?.find((one) => one.title === title);

    // THEN
    expect(example?.result).toContain(values.join("、"));
    expect(example?.result).toContain(`カウンタは ${counter} になる`);
  });

  it("方式と設定の組ごとに、振る値とカウンタを 1 行に出す", () => {
    // WHEN
    const rows = renderToStaticMarkup(<AutoIncrementValues />)
      .split("<tr>")
      .slice(2)
      .map((row) =>
        row
          .split("<td>")
          .slice(1)
          .map((cell) => cell.replaceAll(/<[^>]*>/g, "")),
      );

    // THEN
    expect(rows).toEqual(
      NUMBERED.map(({ offset, increment, method, values, counter }) => [
        String(offset),
        String(increment),
        method,
        values.join("、"),
        String(counter),
      ]),
    );
  });
});
