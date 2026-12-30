import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it, vi } from "vite-plus/test";
import { addressOf, entries, type Entry, type Item } from "../entries";
import { StepDetails } from "./step-details";

// The tests have no address to read the route from
vi.mock("../../../route/route", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../../route/route")>()),
  useRoute: () => ({ page: "model", params: new URLSearchParams() }),
}));

const flowOf = (steps: Record<string, Item>): Entry => ({
  module: "",
  key: "flows.one",
  collection: "flows",
  id: "one",
  name: "",
  item: { steps },
});

const shown = (entry: Entry, id: string): string =>
  renderToStaticMarkup(<StepDetails entry={entry} id={id} onClose={() => {}} />);

const namesIn = (markup: string): string[] => [...markup.matchAll(/<dt>([^<]*)<\/dt>/g)].map(([, name]) => name);

const listedIn = (markup: string): string[] =>
  [...markup.matchAll(/<li><span>([^<]*)<\/span><\/li>/g)].map(([, text]) => text);

describe("StepDetails", () => {
  it("names the fields of a step in Japanese, and its mode by the name of the mode", () => {
    // GIVEN
    const entry = flowOf({
      one: {
        kind: "action",
        text: "消す",
        actor: "パージ",
        recipient: "バッファプール",
        mode: "pessimistic",
        phase: "次の mini-transaction",
        notes: ["すぐに取れなければ、待って取る"],
        next: "two",
      },
    });

    // WHEN
    const markup = shown(entry, "one");

    // THEN
    expect(namesIn(markup)).toEqual(["行うもの", "受け取るもの", "モード", "行う時点", "注記"]);
    expect(markup).toContain("<span>悲観モード</span>");
    expect(markup).not.toContain("pessimistic");
  });

  it("writes each latch and each quantity of a step as a sentence", () => {
    // GIVEN
    const entry = flowOf({
      one: {
        kind: "decision",
        question: "空きが足りるか",
        latches: [
          { action: "acquire", on: "リーフノード", mode: "X" },
          { action: "release", on: "ツリー" },
          { action: "release", on: "ラッチ" },
        ],
        quantities: [
          { part: "question", subject: "空き extent の数", op: ">=", value: 2, unit: "つ", given: "通常と undo" },
          { subject: "行数", op: "<=", value: "テーブルの行数の半分" },
        ],
      },
    });

    // WHEN
    const markup = shown(entry, "one");

    // THEN
    expect(namesIn(markup)).toEqual(["ラッチの操作", "数量"]);
    expect(listedIn(markup)).toEqual([
      "リーフノードのラッチを X で取る",
      "ツリーラッチを解放する",
      "ラッチを解放する",
      "空き extent の数 ≥ 2 つ (通常と undo)",
      "行数 ≤ テーブルの行数の半分",
    ]);
  });

  it("leaves no field of a step of the models under the name that the model gives it", () => {
    // GIVEN
    const flows = entries.filter(({ collection }) => collection === "flows");

    // WHEN
    const unnamed = flows.flatMap((entry) =>
      Object.keys(entry.item.steps as object).flatMap((id) =>
        namesIn(shown(entry, id))
          .filter((name) => /^[a-z]+$/i.test(name))
          .map((name) => [addressOf(entry), id, name]),
      ),
    );

    // THEN
    expect(unnamed).toEqual([]);
  });
});
