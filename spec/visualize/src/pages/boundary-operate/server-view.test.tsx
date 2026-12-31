import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vite-plus/test";
import { changed } from "./controls";
import { examples } from "./examples";
import { Explanations, placeOf } from "./explanation";
import { ruleOf } from "./model-text";
import { ServerView } from "./server-view";
import { everyStatement, play } from "./testing/play";
import { TABLE } from "./scale";

const countOf = (markup: string, name: string): number =>
  markup.match(new RegExp(`class="[^"]*\\b${name}\\b`, "g"))?.length ?? 0;

const drawn = ({ conditions }: (typeof examples)[number]) =>
  play({ conditions, table: TABLE }).frames.map((frame) => ({
    frame,
    markup: renderToStaticMarkup(<ServerView frame={frame} conditions={conditions} table={TABLE} />),
  }));

describe("ServerView", { timeout: 60_000 }, () => {
  it("draws every step of a statement", () => {
    return everyStatement(({ conditions, table, frames }) => {
      for (const frame of frames) {
        // WHEN
        const markup = renderToStaticMarkup(<ServerView frame={frame} conditions={conditions} table={table} />);

        // THEN
        expect(markup.replaceAll(/<[^>]*>/g, "\n")).not.toMatch(/undefined|NaN|null|\[object/);
      }
    });
  });

  it("marks the records that the step read, the cursor and the locks", () => {
    for (const { frame, markup } of examples.flatMap(drawn)) {
      // THEN
      const { read = [], server } = frame;
      expect(countOf(markup, "is-read")).toBe(read.length);
      expect(countOf(markup, "is-cursor")).toBe(server.opened?.cursor === undefined ? 0 : 1);
      expect(countOf(markup, "is-locked")).toBe(server.transaction.locks.length);
      expect(markup.includes("この時点では、B+Tree を読んでいない")).toBe(frame.read?.length === 0);
    }
  });

  it("says that the cursor stands before the record that the storage engine reads again", () => {
    // GIVEN
    const frames = examples.flatMap(drawn);
    const isReadAgain = ({ server }: (typeof frames)[number]["frame"]) => server.opened?.cursor?.isReadAgain === true;

    // THEN
    expect(frames.some(({ frame }) => isReadAgain(frame))).toBe(true);
    for (const { frame, markup } of frames) {
      expect(markup.includes("のレコードの手前 (次に読むときは、このレコードから)")).toBe(isReadAgain(frame));
      expect(markup.includes("カーソル (このレコードの手前)")).toBe(isReadAgain(frame));
    }
  });

  it("points at the asking part, and at every part that the step changes", () => {
    for (const { frame, markup } of examples.flatMap(drawn)) {
      // THEN
      const parts = frame.server.opened === undefined ? ["tableCache", "opened", "received", "transaction"] : undefined;
      const focused = parts === undefined ? frame.focus : frame.focus.filter((part) => parts.includes(part));
      expect(countOf(markup, "is-focused")).toBe(focused.length);
      expect(countOf(markup, "is-asker")).toBe(frame.request === undefined ? 0 : 1);
    }
  });

  it("writes the row of the table of the operations on the border", () => {
    // WHEN
    const [search] = drawn(examples[0]).filter(({ frame }) => frame.request?.name === "キーで探す");

    // THEN
    expect(search.markup).toContain("キーか、その前方のカラム、探し方");
    expect(search.markup).toContain("a = 3、「以上」");
    expect(search.markup).toContain("見つけた行");
    expect(search.markup).toContain("a = 3、b = 2 の行");
    expect(search.markup).toContain("見つからない、使えないインデックス");
  });
});

describe("Explanations", () => {
  it("shows of the operations the one of the step alone, and colors the row of another rule", () => {
    // WHEN
    const markup = renderToStaticMarkup(
      <Explanations
        rules={[
          { rule: "operations", part: "rows.次の行を読む" },
          { rule: "search-mode", part: "rows.前方が一致する最後かその前" },
          { rule: "who-checks-range-end", part: "otherwise" },
        ]}
      />,
    );

    // THEN
    expect(markup).toContain("直前に返した行の次の行");
    expect(markup).not.toContain("直前に返した行の前の行");
    expect(markup).toContain('data-applies="7"');
    expect(markup).toContain('data-applies="otherwise"');
  });

  it("finds the place of a case and of a row", () => {
    expect(placeOf(ruleOf("stop-filling")!, "cases.2")).toBe("2");
    expect(placeOf(ruleOf("search-mode")!, "rows.一致")).toBe("1");
  });

  it("names the note that applies apart from the case of the same number", () => {
    // WHEN
    const markup = renderToStaticMarkup(<Explanations rules={[{ rule: "who-checks-range-end", part: "notes.2" }]} />);

    // THEN
    expect(markup).toContain('data-applies="notes.2"');
    expect(markup).toContain("インデックス条件を渡しても、サーバーも行を受け取るたびに比べる");
  });
});

describe("changed", () => {
  it("keeps the index condition in a scan from the upper end", () => {
    // GIVEN
    const { conditions } = examples.find(({ title }) => title === "インデックス条件を渡す")!;

    // THEN
    expect(changed(conditions, { isBackward: true })).toEqual({ ...conditions, isBackward: true, hasCondition: true });
    expect(changed(conditions, { isPoint: true })).toEqual({ ...conditions, isPoint: true });
  });
});
