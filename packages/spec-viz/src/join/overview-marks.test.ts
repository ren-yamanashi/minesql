import { describe, expect, it } from "vite-plus/test";
import { overviewMarks } from "./overview-marks.ts";

describe("overviewMarks", () => {
  it("places a mark over each box the drawing shows, in the coordinates of the frame", () => {
    // GIVEN
    const frame = { left: 100, top: 50, width: 600, height: 400 };
    const boxes = new Map([
      ["server.acl", { left: 300, top: 200, width: 120, height: 60 }],
      ["server.hidden", { left: 0, top: 0, width: 0, height: 0 }],
    ]);

    // WHEN
    const result = overviewMarks(frame, ["server.acl", "server.hidden", "server.none"], (fqn) => boxes.get(fqn));

    // THEN
    expect(result).toEqual([{ fqn: "server.acl", left: 200, top: 150, width: 120, height: 60 }]);
  });
});
