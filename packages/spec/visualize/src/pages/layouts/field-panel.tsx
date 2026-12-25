import type { ReactNode } from "react";
import { useRoute } from "../../route/route";
import { byteRange, partsOf, type Cell } from "./band";
import { layoutModel, type Field, type Layout } from "./layout-model";
import { kindTexts } from "./legend";
import { ReferenceList, SourceLines } from "./reference-list";
import { referencesFrom, referencesTo } from "./references";
import { insideOf, layoutHref, nameOf } from "./view";

export const byteOrders = { big: "ビッグエンディアン", little: "リトルエンディアン" } as const;

const growTexts = { forward: "後ろへ伸びる", backward: "先頭方向へ伸びる" } as const;

function Row({ term, children }: { term: string; children: ReactNode }) {
  return (
    <>
      <dt>{term}</dt>
      <dd>{children}</dd>
    </>
  );
}

function Values({ title, values }: { title: string; values: Record<string, string> | undefined }) {
  if (values === undefined) return null;
  return (
    <>
      <h4>{title}</h4>
      <table className="layouts-values">
        <tbody>
          {Object.entries(values).map(([value, meaning]) => (
            <tr key={value}>
              <th>{value}</th>
              <td>{meaning}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </>
  );
}

function Parts({ id, field }: { id: string; field: Field }) {
  const route = useRoute();
  const parts = partsOf(field);
  if (parts.length === 0) return null;
  const inside = insideOf(id, field.name);
  return (
    <>
      <h4>欄の内訳 (並びの順)</h4>
      <ol className="layouts-parts">
        {parts.map((part) => {
          const nesting = inside.find((candidate) => candidate.part === part.name);
          return (
            <li key={part.name}>
              <strong>{part.name}</strong>
              <span>{part.position === "" ? part.size : part.position}</span>
              {part.value !== undefined && <span>値は {part.value}</span>}
              {nesting && <a href={layoutHref(route, nesting.child)}>{nameOf(nesting.child)} を開く</a>}
            </li>
          );
        })}
      </ol>
    </>
  );
}

type Props = { id: string; layout: Layout; field: Field; cell: Cell };

export function FieldPanel({ id, layout, field, cell }: Props) {
  const route = useRoute();
  const range = byteRange(cell);
  const order = field.byteOrder ?? layout.byteOrder;
  const whole = insideOf(id, field.name).filter((nesting) => nesting.part === undefined);
  return (
    <aside className="layouts-panel">
      <a className="layouts-close" href={layoutHref(route, id)}>
        閉じる
      </a>
      <p className="layouts-panel-kind">欄</p>
      <h3>{field.name}</h3>
      {field.meaning && <p>{field.meaning}</p>}
      {whole.map((nesting) => (
        <a key={nesting.child} className="layouts-open" href={layoutHref(route, nesting.child)}>
          {nesting.via === undefined ? "中の配置" : "規則の 1 つの場合"}「{nameOf(nesting.child)}」を開く
        </a>
      ))}
      <dl>
        <Row term="長さ">
          {cell.size}
          {cell.size !== kindTexts[cell.kind] && cell.kind !== "unstated" && ` (${kindTexts[cell.kind]})`}
        </Row>
        <Row term="位置">{cell.position}</Row>
        {range !== undefined && <Row term="バイトの範囲">{range}</Row>}
        {field.until && <Row term="終わり">{field.until}</Row>}
        {field.grows && <Row term="伸びる向き">{growTexts[field.grows]}</Row>}
        {field.when && <Row term="条件">{field.when}</Row>}
        {order && (cell.bits ?? 0) > 8 && <Row term="バイトの順">{byteOrders[order]}</Row>}
      </dl>
      <Values title="値の意味" values={field.values} />
      <Values title="印のビット" values={field.flags} />
      <Parts id={id} field={field} />
      <ReferenceList
        subject="この欄"
        references={[...referencesTo(layoutModel, id, field.name), ...referencesFrom(layoutModel, id, field.name)]}
      />
      <SourceLines file={layoutModel.module.file} source={layout.source} />
    </aside>
  );
}
