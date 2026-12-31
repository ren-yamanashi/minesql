import * as fc from "fast-check";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vite-plus/test";
import { entryText } from "./server";
import { ServerView } from "./server-view";
import { FIELDS } from "./simulate/record-contents";
import { framesOf, lastOf } from "./testing/frames";
import { moves, play } from "./testing/play";

const textOf = (markup: string): string => markup.replaceAll(/<[^>]*>/g, "\n");
const viewOf = (title: string, at: (step: string) => boolean): string => {
  const frame = framesOf(title).find(({ path }) => path.some(({ step }) => at(step)));
  return renderToStaticMarkup(<ServerView server={frame?.server ?? lastOf([])} />);
};

describe("ServerView", () => {
  it("draws every step with all the entries and all the records that there are", () => {
    return fc.assert(
      // GIVEN
      fc.property(moves, (list) => {
        play(list, ({ frames }) => {
          for (const { server, focus } of frames) {
            // WHEN
            const markup = renderToStaticMarkup(<ServerView server={server} focus={focus} />);

            // THEN
            const text = textOf(markup);
            expect(text).not.toMatch(/undefined|NaN|null|\[object/);
            for (const entry of server.index?.entries ?? server.newTable?.entries ?? [])
              expect(text).toContain(entryText(entry));
            for (const { kind, target } of server.ddlLog) {
              expect(text).toContain(kind);
              expect(text).toContain(target);
            }
            const { blocks = [], memory = [] } = server.rowLog ?? {};
            expect(markup.match(/aria-pressed/g) ?? []).toHaveLength(blocks.flat().length + memory.length);
          }
        });
      }),
      { numRuns: 50 },
    );
  });

  it("shows the bytes of the last record until the reader chooses another", () => {
    // WHEN
    const text = textOf(viewOf("主キーを (c, id) に変える間に、c を更新する", (step) => step === "write-row-log"));

    // THEN
    expect(text).toContain("更新 id 20、c 38、前 (15, 20)");
    for (const name of FIELDS.filter((one) => one !== "トランザクション ID")) expect(text).toContain(`\n${name}\n`);
    expect(text).toMatch(/合計\s+45\s/);
  });

  it("draws the names of both tables after each rename", () => {
    // WHEN
    const text = textOf(viewOf("主キーを (c, id) に変える間に、c を更新する", (step) => step === "drop-old-table"));

    // THEN
    expect(text).toMatch(/テーブル\s+#sql-ib2\s+の行/);
    expect(text).toMatch(/新しいテーブル\s+t\s+の行/);
  });
});
