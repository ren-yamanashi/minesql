import { useState } from "react";
import { useRoute } from "../../route/route";
import { BandLevel } from "./band-level";
import { FieldTable } from "./field-table";
import { levelsOf } from "./levels";
import { useWidth } from "./use-width";
import "./layouts.css";

export default function LayoutsPage() {
  const { params } = useRoute();
  const [ref, width] = useWidth(1040);
  const [pointed, setPointed] = useState<string>();
  const place = (name: string) => params.get(name) ?? undefined;
  const levels = levelsOf({ layout: place("layout"), within: place("within"), field: place("field") });
  const lowest = levels[levels.length - 1];
  return (
    <div className="layouts-page">
      <div ref={ref} className="layouts-figure">
        {levels.map((level) => (
          <BandLevel
            key={level.id}
            level={level}
            width={width}
            {...(level === lowest ? { pointed, onPoint: setPointed } : {})}
          />
        ))}
      </div>
      {levels.some(({ cells }) => cells.some(({ bits }) => bits === undefined)) && (
        <p className="layouts-legend">
          <i /> 長さが決まっていない
        </p>
      )}
      <h2>{lowest.title.replace(/の欄$/, "")}の欄</h2>
      <FieldTable level={lowest} pointed={pointed} onPoint={setPointed} />
    </div>
  );
}
