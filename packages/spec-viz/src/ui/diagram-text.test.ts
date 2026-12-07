import { describe, expect, it } from "vite-plus/test";
import type { UiTexts } from "../../site/ui-texts.ts";
import {
  elementReadout,
  elementTree,
  lineReadout,
  type Readout,
  type TextItem,
  titleText,
  type ViewElement,
  type ViewLine,
} from "./diagram-text.ts";

const texts: UiTexts["diagram"] = {
  element: "要素",
  line: "線",
  elements: "図の要素",
  lines: "図の線",
  described: "{title}: {description}",
  opensView: "{label}。Enter で{title}のページに移ります",
  forward: "{source} から {target} へ: {label}",
  both: "{source} と {target} の間: {label}",
  opensRelation: "{label}。Enter でこの線の仕様のページに移ります",
};

const client: ViewElement = { id: "client", title: "クライアント\n(MySQL Shell など)", description: "", parent: null };
const server: ViewElement = { id: "server", title: "サーバー", description: "", parent: null };
const conn: ViewElement = {
  id: "server.conn",
  title: "コネクション\nハンドラー",
  description: "接続を受け付ける",
  parent: "server",
  navigateTo: "connection",
};
const engine: ViewElement = {
  id: "server.engine",
  title: "ストレージエンジン",
  description: "永続化する",
  parent: "server",
};

describe("elementReadout", () => {
  it("reads an element that opens a page as its title and description and where Enter leads, and stops the keyboard at it", () => {
    // GIVEN: output(Readout)
    const expected: Readout = {
      label: "コネクション ハンドラー: 接続を受け付ける。Enter でコネクション ハンドラーのページに移ります",
      focusable: true,
    };

    // WHEN
    const result = elementReadout(conn, texts);

    // THEN
    expect(result).toEqual(expected);
  });

  it("stops the keyboard at an element with a description only, and not at one with a title only", () => {
    // WHEN
    const result = [engine, client].map((element) => elementReadout(element, texts));

    // THEN
    expect(result).toEqual([
      { label: "ストレージエンジン: 永続化する", focusable: true },
      { label: "クライアント (MySQL Shell など)", focusable: false },
    ]);
  });
});

describe("lineReadout", () => {
  it("reads a line both ways as between its ends, and stops the keyboard only at a line that opens a page", () => {
    // GIVEN: input(ViewLine)
    const line: ViewLine = { id: "a", source: "client", target: "server.conn", label: "メッセージ", dir: "both" };

    // WHEN
    const result = [true, false].map((opens) => lineReadout(line, [client, conn], texts, opens));

    // THEN
    expect(result).toEqual([
      {
        label:
          "クライアント (MySQL Shell など) と コネクション ハンドラー の間: メッセージ。Enter でこの線の仕様のページに移ります",
        focusable: true,
      },
      { label: "クライアント (MySQL Shell など) と コネクション ハンドラー の間: メッセージ", focusable: false },
    ]);
  });

  it("reads a backward line in its direction, and a line without a label without a separator", () => {
    // GIVEN: input(ViewLine[])
    const lines: ViewLine[] = [
      { id: "a", source: "server.conn", target: "server.engine", label: "読む", dir: "back" },
      { id: "b", source: "server.conn", target: "server.engine", label: null },
    ];

    // WHEN
    const result = lines.map((line) => lineReadout(line, [conn, engine], texts, false).label);

    // THEN
    expect(result).toEqual([
      "ストレージエンジン から コネクション ハンドラー へ: 読む",
      "コネクション ハンドラー から ストレージエンジン へ",
    ]);
  });

  it("reads a line in the direction its arrows point: to its source when only the source has one, both ways when both do", () => {
    // GIVEN: input(ViewLine[])
    const lines: ViewLine[] = [
      { id: "a", source: "server.conn", target: "server.engine", label: "行", head: "none", tail: "normal" },
      { id: "b", source: "server.conn", target: "server.engine", label: "行", head: "normal", tail: "normal" },
      { id: "c", source: "server.conn", target: "server.engine", label: "行", head: "normal" },
    ];

    // WHEN
    const result = lines.map((line) => lineReadout(line, [conn, engine], texts, false).label);

    // THEN
    expect(result).toEqual([
      "ストレージエンジン から コネクション ハンドラー へ: 行",
      "コネクション ハンドラー と ストレージエンジン の間: 行",
      "コネクション ハンドラー から ストレージエンジン へ: 行",
    ]);
  });

  it("reads a label broken where the drawing breaks its line as one line", () => {
    // GIVEN: input(ViewLine)
    const line: ViewLine = {
      id: "a",
      source: "server.conn",
      target: "server.engine",
      label: "確定した並びと\nアクセス",
    };

    // WHEN
    const result = lineReadout(line, [conn, engine], texts, false).label;

    // THEN
    expect(result).toBe("コネクション ハンドラー から ストレージエンジン へ: 確定した並びとアクセス");
  });
});

describe("elementTree", () => {
  it("puts each element under the element that contains it, in the order of the view", () => {
    // GIVEN: output(TextItem[])
    const expected: TextItem[] = [
      { key: "client", text: "クライアント (MySQL Shell など)", children: [] },
      {
        key: "server",
        text: "サーバー",
        children: [
          { key: "server.conn", text: "コネクション ハンドラー: 接続を受け付ける", children: [] },
          { key: "server.engine", text: "ストレージエンジン: 永続化する", children: [] },
        ],
      },
    ];

    // WHEN
    const result = elementTree([client, server, conn, engine], texts);

    // THEN
    expect(result).toEqual(expected);
  });
});

describe("titleText", () => {
  it("drops a line break inside a word, and keeps a space written before a line break", () => {
    // GIVEN: input(titles broken where the drawing breaks them)
    const titles = ["アカウント\n照合ハンドラ", "内部セッション \n(実行ユーザーを持つ)", "認証ハンドラ"];

    // WHEN
    const read = titles.map(titleText);

    // THEN
    expect(read).toEqual(["アカウント照合ハンドラ", "内部セッション (実行ユーザーを持つ)", "認証ハンドラ"]);
  });
});
