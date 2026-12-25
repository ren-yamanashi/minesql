import { Suspense, useMemo } from "react";
import { href, hrefWith, useRoute } from "../../route/route";
import { VariantSwitch, useVariant, type Variant } from "../../variant/variant";
import type { Detail } from "./box-size";
import { Canvas } from "./canvas";
import { toDiagram, type Entry } from "./diagram";
import { Legend } from "./legend";
import type { Direction } from "./likec4";
import { Panel } from "./panel";
import { structureModel } from "./structure-model";
import { Unrelated } from "./unrelated";
import { views } from "./views";
import "./structure.css";

const entries: readonly Variant<Entry>[] = [
  { name: "whole", label: "1 つの箱" },
  { name: "part", label: "使う構成要素まで" },
];
const allDetails: readonly Variant<Detail>[] = [
  { name: "summary", label: "要約" },
  { name: "full", label: "要約・種類・属性" },
  { name: "names", label: "名前" },
];
const allDirections: readonly Variant<Direction>[] = [
  { name: "LR", label: "左から右" },
  { name: "TB", label: "上から下" },
];

/** `useVariant` takes the first variant when the route names none. */
function startingWith<Name extends string>(variants: readonly Variant<Name>[], first: Name): Variant<Name>[] {
  return [...variants].sort((a, b) => Number(b.name === first) - Number(a.name === first));
}

export default function StructurePage() {
  const route = useRoute();
  const view = views.find((candidate) => candidate.name === route.params.get("view")) ?? views[0];
  const entry = useVariant(entries, "entry");
  const details = startingWith(allDetails, view.detail);
  const detail = useVariant(details, "detail");
  const directions = startingWith(allDirections, view.direction);
  const direction = useVariant(directions, "direction");
  const diagram = useMemo(() => toDiagram(structureModel, view, entry), [view, entry]);
  const named = route.params.get("element") ?? "";
  const selected = named in structureModel.elements ? named : undefined;
  const select = (element: string | undefined): void => window.location.replace(hrefWith(route, { element }));
  const id = [view.name, entry, detail, direction].join("_");

  return (
    <div className="structure">
      <header className="structure-header">
        <nav className="structure-tabs" aria-label="図の範囲">
          {views.map(({ name, tab }) => (
            <a
              key={name}
              href={href("structure", { view: name })}
              aria-current={name === view.name ? "page" : undefined}
            >
              {tab}
            </a>
          ))}
        </nav>
        <div>
          <h1>{view.question}</h1>
          <p className="structure-muted">{view.title}。箱を押すと詳細が出る。箱は動かせて、位置はこのブラウザに残る</p>
        </div>
      </header>
      <Legend diagram={diagram} />
      {diagram.withoutKind.length > 0 && (
        <p className="structure-warning" role="alert">
          関係の種類が決まっていない: {diagram.withoutKind.join("、")} (src/pages/structure/relation-kinds.ts に足す)
        </p>
      )}
      <div className="structure-body">
        <div className="structure-canvas">
          <Suspense fallback={<p>図を配置しています</p>}>
            <Canvas key={id} {...{ id, diagram, detail, direction, selected }} onSelect={select} />
          </Suspense>
        </div>
        {selected !== undefined && (
          <aside className="structure-panel" aria-label="押した箱の詳細">
            <Panel model={structureModel} elementId={selected} onSelect={select} onClose={() => select(undefined)} />
          </aside>
        )}
        {selected === undefined && <Unrelated model={structureModel} ids={diagram.unrelated} onSelect={select} />}
      </div>
      <footer className="structure-variants">
        {view.shows === "neighbours" && <VariantSwitch title="B+Tree の描き方" variants={entries} param="entry" />}
        <VariantSwitch title="箱の中身" variants={details} param="detail" />
        <VariantSwitch title="向き" variants={directions} param="direction" />
      </footer>
    </div>
  );
}
