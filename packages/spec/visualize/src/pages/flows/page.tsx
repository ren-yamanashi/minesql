import { useMemo } from "react";
import { href, useRoute } from "../../route/route";
import { useVariant, VariantSwitch, type Variant } from "../../variant/variant";
import { FlowDiagram } from "./diagram/flow-diagram";
import { FlowMap } from "./entry/flow-map";
import { FlowMatrix, MatrixLegend } from "./entry/flow-matrix";
import { graphOf } from "./graph";
import { FlowLegend, MapLegend } from "./legend";
import { FlowPanel } from "./panel/flow-panel";
import { StepPanel } from "./panel/step-panel";
import { SelectionProvider, useRouteSelection } from "./selection";
import type { DecisionShape } from "./size";
import { model } from "./types";
import "./flows.css";
import "./boxes.css";
import "./panel/panel.css";
import "./entry/entry.css";

const boxVariants: Variant<"grouped" | "steps">[] = [
  { name: "grouped", label: "続く動作をまとめる" },
  { name: "steps", label: "1 段ずつ" },
];
const shapeVariants: Variant<DecisionShape>[] = [
  { name: "hexagon", label: "六角形" },
  { name: "diamond", label: "ひし形" },
];
const entryVariants: Variant<"matrix" | "map">[] = [
  { name: "matrix", label: "表" },
  { name: "map", label: "つながりの図" },
];

function Entry() {
  const entry = useVariant(entryVariants, "entry");
  return (
    <div className="flows-page">
      <header className="flows-head">
        <div className="flows-title">
          <h1>{model.module.name} の流れの一覧</h1>
          <p>どの振る舞いが、どの焦点の流れで書かれ、どの流れからどの流れへ移れるか</p>
        </div>
        <VariantSwitch title="一覧の形" variants={entryVariants} param="entry" />
        {entry === "matrix" ? <MatrixLegend /> : <MapLegend />}
      </header>
      {entry === "matrix" ? <FlowMatrix /> : <FlowMap />}
    </div>
  );
}

function Detail({ flowId }: { flowId: string }) {
  const { name, of, steps } = model.flows[flowId];
  const grouped = useVariant(boxVariants, "boxes") === "grouped";
  const shape = useVariant(shapeVariants, "shape");
  const selection = useRouteSelection();
  const step = selection.step !== undefined && selection.step in steps ? selection.step : undefined;
  const graph = useMemo(() => graphOf(model, flowId, grouped), [flowId, grouped]);
  const focus = model.elements[of].name;
  return (
    <SelectionProvider value={{ ...selection, step }}>
      <div className="flows-page">
        <header className="flows-head">
          <div className="flows-title">
            <a href={href("flows")}>← 流れの一覧</a>
            <h1>
              {name}
              <span className="flows-focus">焦点: {focus}</span>
            </h1>
            <p>「{name}」では何がどの順に起き、どこで分かれるか</p>
          </div>
          <div className="flows-switches">
            <VariantSwitch title="動作の箱" variants={boxVariants} param="boxes" />
            <VariantSwitch title="分岐の形" variants={shapeVariants} param="shape" />
          </div>
          <FlowLegend shape={shape} grouped={grouped} graph={graph} />
        </header>
        <div className="flows-body">
          <FlowDiagram flowId={flowId} step={step} grouped={grouped} shape={shape} />
          <aside className="flows-panel" aria-label="段の内容">
            {step === undefined ? <FlowPanel flowId={flowId} /> : <StepPanel flowId={flowId} stepId={step} />}
          </aside>
        </div>
      </div>
    </SelectionProvider>
  );
}

export default function FlowsPage() {
  const flowId = useRoute().params.get("flow");
  if (flowId === null) return <Entry />;
  if (!(flowId in model.flows)) {
    return (
      <p className="flows-missing">
        流れ「{flowId}」はモデルにありません。<a href={href("flows")}>流れの一覧</a>
      </p>
    );
  }
  return <Detail flowId={flowId} />;
}
