import { useMemo, useState } from "react";
import { FigureMap } from "../redo-overview/figure-map";
import { Controls } from "./controls";
import { DEFAULT_SETTING } from "./figures/whole";
import { recoveryLevelsOf } from "./levels";
import { partTexts } from "./parts";

/** The steps of a startup as a map: coming closer to a step shows what is inside. */
export default function RecoveryOverviewPage() {
  const [setting, setSetting] = useState(DEFAULT_SETTING);
  const map = useMemo(() => recoveryLevelsOf(setting), [setting]);
  return (
    <div className="recovery-page">
      <Controls setting={setting} onChange={setSetting} />
      <FigureMap map={map} texts={partTexts} />
    </div>
  );
}
