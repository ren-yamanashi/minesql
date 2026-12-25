import { useRoute } from "../../route/route";
import { useVariant, VariantSwitch, type Variant } from "../../variant/variant";
import { bandOf, type Band } from "./band";
import { BandFold } from "./band-fold";
import { BandLine } from "./band-line";
import { byteOrders, FieldPanel } from "./field-panel";
import { FieldTable } from "./field-table";
import { canFold, equalSpans, scaledSpans } from "./geometry";
import { layoutModel, type Layout } from "./layout-model";
import { LayoutPanel } from "./layout-panel";
import { Legend } from "./legend";
import { acrossBase } from "./nesting";
import { useWidth } from "./use-width";
import { layoutHref, nameOf, nestings } from "./view";

const MIN_CELL = 98;
/** For a layout of so many fields that MIN_CELL leaves nothing to share out by the lengths. */
const MIN_CELL_OF_MANY = 62;

type BandVariant = "fold" | "scaled" | "equal";
const fold: Variant<BandVariant> = { name: "fold", label: "長さどおり (折り返し)" };
const line: Variant<BandVariant>[] = [
  { name: "scaled", label: "1 行 (長さに応じた幅)" },
  { name: "equal", label: "1 行 (等幅)" },
];

const tables: Variant<"table" | "none">[] = [
  { name: "table", label: "帯と表" },
  { name: "none", label: "帯だけ" },
];

const widthNotes: Record<BandVariant, string> = {
  fold: "幅は長さに比例する",
  scaled: "幅は長さに比例する (最小の幅の欄と、固定長でない欄を除く)",
  equal: "幅は長さを表さない",
};

function offsetNote(band: Band): string {
  const counted = band.cells.filter((cell) => cell.start !== undefined).length;
  if (counted === 0) return "オフセットは、モデルから計算できない";
  const note = "帯の上の数字はオフセット (バイト)";
  return counted === band.cells.length ? note : `${note}。数字の無い欄は、モデルから計算できない`;
}

function Facts({ id, layout }: { id: string; layout: Layout }) {
  const route = useRoute();
  const parents = nestings.filter((nesting) => nesting.child === id);
  const facts = [
    `対象: ${layoutModel.elements[layout.of]?.name ?? layout.of}`,
    `位置の基準: ${layout.base}`,
    layout.given && `前提: ${layout.given}`,
    layout.byteOrder && `バイトの順: ${byteOrders[layout.byteOrder]}`,
  ].filter((fact) => fact !== undefined);
  return (
    <div className="layouts-facts">
      {facts.map((fact) => (
        <span key={fact}>{fact}</span>
      ))}
      {parents.map((parent) => (
        <a key={parent.host + parent.field} href={layoutHref(route, parent.host, parent.field)}>
          ↑ {nameOf(parent.host)} の「{parent.field}」
        </a>
      ))}
    </div>
  );
}

/** Where the base is, and the layouts that go on at the other side of it. */
function BaseMark({ id, band }: { id: string; band: Band }) {
  const route = useRoute();
  const backward = band.direction === "backward";
  if (!backward && band.cells[0]?.start !== 0) return null;
  const across = acrossBase(layoutModel, id, nestings);
  return (
    <div className={`layouts-base ${backward ? "is-end" : "is-start"}`}>
      <strong>
        {band.base} ({backward ? "右端" : "左端"})
      </strong>
      {across.length > 0 && <span>{backward ? "右に続く配置:" : "左にある配置:"}</span>}
      {across.map((other) => (
        <a key={other} href={layoutHref(route, other)}>
          {nameOf(other)}
        </a>
      ))}
    </div>
  );
}

export function Detail({ id, layout }: { id: string; layout: Layout }) {
  const route = useRoute();
  const [ref, width] = useWidth(760);
  const band = bandOf(layout);
  const bands = canFold(band.cells) ? [fold, ...line] : line;
  const shape = useVariant(bands, "band");
  const table = useVariant(tables, "table");
  const selected = route.params.get("field") ?? undefined;
  const field = layout.fields.find((candidate) => candidate.name === selected);
  const cell = band.cells.find((candidate) => candidate.name === selected);
  const min = band.cells.length * MIN_CELL < width ? MIN_CELL : MIN_CELL_OF_MANY;
  const spans = shape === "equal" ? equalSpans(band.cells, width) : scaledSpans(band.cells, width, min);
  const hasFixed = band.cells.some((candidate) => candidate.kind === "fixed");
  return (
    <>
      <header className="layouts-head">
        <h1>バイト配置図: {layout.name}</h1>
        <p className="layouts-question">
          {layout.name}では、どの欄がどの順に何{layout.fields.some(({ unit }) => unit === "bit") ? "ビット" : "バイト"}
          で並ぶか
        </p>
        <Facts id={id} layout={layout} />
      </header>
      <div className="layouts-columns">
        <div>
          <div ref={ref} className="layouts-figure">
            {shape === "fold" ? (
              <BandFold layout={id} band={band} width={width} min={MIN_CELL} selected={selected} />
            ) : (
              <BandLine layout={id} band={band} spans={spans} selected={selected} />
            )}
            <BaseMark id={id} band={band} />
          </div>
          <Legend
            kinds={new Set(band.cells.map((candidate) => candidate.kind))}
            conditional={band.cells.some((candidate) => candidate.when !== undefined)}
            notes={[
              band.inAddressOrder ? "左ほどアドレスが小さい" : "左からモデルに書かれた順 (アドレスの順とは限らない)",
              widthNotes[hasFixed ? shape : "equal"],
              offsetNote(band),
            ]}
          />
          <div className="layouts-variants">
            <VariantSwitch title="帯の描き方" variants={bands} param="band" />
            <VariantSwitch title="欄の表" variants={tables} param="table" />
          </div>
          {table === "table" && <FieldTable id={id} layout={layout} band={band} selected={selected} />}
        </div>
        {field && cell ? (
          <FieldPanel id={id} layout={layout} field={field} cell={cell} />
        ) : (
          <LayoutPanel id={id} layout={layout} />
        )}
      </div>
    </>
  );
}
