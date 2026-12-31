import { describe, expect, it } from "vite-plus/test";
import { describeFigures } from "../redo-overview/testing/figure-checks";
import { FORCE_LEVELS } from "./figures/whole";
import { recoveryLevels, recoveryLevelsOf } from "./levels";
import { partTexts } from "./parts";

describeFigures(recoveryLevels, partTexts, []);

const everySetting = FORCE_LEVELS.flatMap((forceLevel) =>
  [false, true].map((isReadOnly) => ({ forceLevel, isReadOnly })),
);

describe.each(everySetting)("with the level $forceLevel and read only $isReadOnly", (setting) => {
  const map = recoveryLevelsOf(setting);

  describeFigures(map, partTexts, []);

  it("changes only the whole picture, and keeps the panels", () => {
    // GIVEN
    const places = Object.keys(recoveryLevels.levels).filter((name) => name !== "");

    // WHEN
    const changed = places.filter((name) => map.levelOf(name.split("/")) !== recoveryLevels.levelOf(name.split("/")));

    // THEN
    expect(changed).toEqual([]);
    expect(map.panels).toBe(recoveryLevels.panels);
  });
});
