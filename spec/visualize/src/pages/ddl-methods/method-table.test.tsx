import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vite-plus/test";
import { changes, methodOf } from "./changes";
import { MethodTable } from "./method-table";

const hrefOf = (id: string): string => `#${id}`;

/** The rows of the body, without what comes before the first row and the row of the names. */
const rowsIn = (markup: string): string[] => markup.split("<tr").slice(2);

const plainOf = (markup: string): string => markup.replaceAll(/<[^>]*>/g, "");

describe("MethodTable", () => {
  it("変更ごとに、方式、作るもの、例外、MySQL との違いを 1 行に出す", () => {
    // WHEN
    const rows = rowsIn(renderToStaticMarkup(<MethodTable chosen={changes[0]} hrefOf={hrefOf} />));

    // THEN
    expect(rows).toHaveLength(changes.length);
    changes.forEach(({ id, row, made, exceptions, mysql }, at) => {
      const text = plainOf(rows[at]);
      expect(rows[at]).toContain(`href="${hrefOf(id)}"`);
      if (row !== undefined) expect(text).toContain(methodOf(row)!.replaceAll("`", ""));
      for (const part of [made ?? "", ...exceptions, mysql?.short ?? ""]) expect(text).toContain(part);
      expect(text.includes("MySQL との違い")).toBe(mysql !== undefined);
    });
  });

  it("選んだ変更の行だけに、印を付ける", () => {
    // GIVEN
    const chosen = changes[3];

    // WHEN
    const rows = rowsIn(renderToStaticMarkup(<MethodTable chosen={chosen} hrefOf={hrefOf} />));

    // THEN
    const marked = changes.filter((_, at) => rows[at].includes('aria-current="true"'));
    expect(marked).toEqual([chosen]);
  });
});
