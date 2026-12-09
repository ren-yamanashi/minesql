import { describe, expect, it } from "vite-plus/test";
import type { SitePage } from "../site/pages.ts";
import { pageWords } from "./page-words.ts";

describe("pageWords", () => {
  it("lists the words of the page under their keys in the order kept, and leaves out ids, references, links, colors, numbers and flags", () => {
    // GIVEN
    const page: SitePage = {
      path: "/m",
      viewId: "m",
      title: "M",
      color: "#123456",
      purpose: "M の役割",
      withoutDiagram: true,
      flows: [
        {
          flows: [
            {
              id: "m/a.md#流れ",
              title: "流れ",
              at: 3,
              source: "flowchart TD",
              vertices: [{ id: "p", label: "受け取る" }],
              arrows: [{ id: "L_p_q_0", from: "p", to: "q", label: "はい" }],
            },
          ],
          notes: { "m/a.md#流れ": [{ text: "補足", children: [{ text: "入れ子の補足", children: [] }] }] },
        },
      ],
      referenceLinks: [{ path: "/m/reference/spec", title: "M の詳細仕様" }],
    };

    // WHEN
    const result = pageWords(page);

    // THEN
    expect(result).toEqual([
      "title: M",
      "purpose: M の役割",
      "title: 流れ",
      "source: flowchart TD",
      "label: 受け取る",
      "label: はい",
      "text: 補足",
      "text: 入れ子の補足",
      "title: M の詳細仕様",
    ]);
  });

  it("reads the words of the objects a key of references also holds, and leaves out the map of the sections' places", () => {
    // GIVEN
    const after = [
      {
        kind: "markdown" as const,
        node: { type: "paragraph" as const, children: [{ type: "text" as const, value: "後の文" }] },
      },
    ];
    const page: SitePage = {
      path: "/r",
      viewId: "r",
      title: "R",
      relationShown: {
        parts: {
          anchors: { "r/a.md#フレーム": "spec-a-フレーム" },
          inside: {
            heading: "What is inside",
            frame: { heading: "フレーム", anchor: "spec-a", before: [], beside: [], after },
          },
        },
      },
    };

    // WHEN
    const result = pageWords(page);

    // THEN
    expect(result).toEqual(["title: R", "heading: What is inside", "heading: フレーム", "value: 後の文"]);
  });

  it("goes on with the lines of words of more than one line indented by two spaces, without the spaces at their ends", () => {
    // GIVEN
    const page: SitePage = { path: "/m", viewId: "m", title: "M", purpose: "1 行目 \n    2 行目\n" };

    // WHEN
    const result = pageWords(page);

    // THEN
    expect(result).toEqual(["title: M", "purpose: 1 行目", "      2 行目", ""]);
  });
});
