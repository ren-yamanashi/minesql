import { describe, expect, it } from "vite-plus/test";
import { redoLevels } from "./levels";
import { partTexts } from "./parts";
import { describeFigures } from "./testing/figure-checks";

// A file is opened by its own name
describeFigures(redoLevels, partTexts, ["files/file"]);

describe("panelAt", () => {
  it.each([
    { place: ["none"], reached: undefined },
    { place: ["buffer", "none"], reached: ["buffer"] },
    { place: ["files", "file", "none"], reached: ["files", "file"] },
  ])("stops at $reached for $place", ({ place, reached }) => {
    // WHEN
    const panel = redoLevels.panelAt(place);

    // THEN
    expect(panel?.place).toEqual(reached);
  });
});
