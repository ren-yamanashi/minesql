import { describe, expect, it } from "vite-plus/test";
import { cellsOf } from "./cells";

describe("cellsOf", () => {
  it("レコード、図の主題のレコード、削除マークつきのレコード、空きを、大きさつきで返す", () => {
    // WHEN
    const cells = cellsOf("10 +25:2 -30 _");

    // THEN
    expect(cells).toEqual([
      { text: "10", size: 1, kind: "record" },
      { text: "25", size: 2, kind: "moved" },
      { text: "30", size: 1, kind: "deleted" },
      { text: "", size: 1, kind: "free" },
    ]);
  });
});
