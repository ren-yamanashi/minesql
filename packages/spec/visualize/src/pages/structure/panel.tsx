import { itemHref } from "../../item/item-href";
import { roleLabels } from "./box";
import { kindOf } from "./diagram";
import { LineSample } from "./legend";
import { REASON_CAPTION, refText, sourceText } from "./panel-text";
import { lineKinds, relationKinds } from "./relation-kinds";
import type { Attribute, Kind, Relation, StructureModel } from "./structure-model";

type Props = { model: StructureModel; elementId: string; onSelect: (elementId: string) => void };

function attributeText({ summary, note, values, when }: Attribute): string {
  const parts = [summary, note, values && `値: ${values.join(" / ")}`, when && `持つとき: ${when}`];
  return parts.filter((part) => part !== undefined).join("。");
}

function Items({ title, items }: { title: string; items: [string, string][] }) {
  if (items.length === 0) return null;
  return (
    <section>
      <h3>{title}</h3>
      <ul>
        {items.map(([name, text]) => (
          <li key={name}>
            <b>{name}</b>
            {text !== "" && <p>{text}</p>}
          </li>
        ))}
      </ul>
    </section>
  );
}

function RelationItem({ id, relation, model, elementId, onSelect }: Props & { id: string; relation: Relation }) {
  const kind = kindOf(id);
  const outgoing = relation.from === elementId;
  const other = outgoing ? relation.to : relation.from;
  return (
    <li>
      <div className="structure-panel-relation">
        {!outgoing && (
          <button type="button" onClick={() => onSelect(other)}>
            {model.elements[other].name}
          </button>
        )}
        <LineSample kind={kind} />
        {outgoing && (
          <button type="button" onClick={() => onSelect(other)}>
            {model.elements[other].name}
          </button>
        )}
      </div>
      <p>
        {lineKinds[kind].label}: {relation.label ?? lineKinds[kind].verb}
      </p>
      {relation.count !== undefined && <p>個数: {relation.count}</p>}
      <p>
        出典: {model.module.file.split("/").at(-1)} {sourceText(relation.source)}
      </p>
      {relationKinds[id] !== undefined && (
        <p className="structure-reason">
          <span>{REASON_CAPTION}</span>
          {relationKinds[id].reason}
        </p>
      )}
    </li>
  );
}

export function Panel({ model, elementId, onSelect, onClose }: Props & { onClose: () => void }) {
  const element = model.elements[elementId];
  const role = element.boundary ? "outside" : element.parent === undefined ? "module" : "element";
  const relations = Object.entries(model.relations).filter(
    ([, { from, to }]) => from === elementId || to === elementId,
  );
  const children = Object.entries(model.elements).filter(([, { parent }]) => parent === elementId);
  const rules = Object.values(model.rules).filter((rule) => rule.of === elementId).length;
  const kinds = Object.entries(element.kinds ?? {}).map(([name, kind]: [string, Kind]): [string, string] => [
    name,
    kind.summary ?? "",
  ]);
  const attributes = Object.entries(element.attributes ?? {}).map(([name, value]): [string, string] => [
    name,
    attributeText(value),
  ]);
  return (
    <div className="structure-panel-body">
      <div className="structure-panel-top">
        <span>{roleLabels[role]}</span>
        <button type="button" onClick={onClose}>
          閉じる
        </button>
      </div>
      <h2>{element.name}</h2>
      <p>{element.summary ?? "要約はモデルに無い"}</p>
      {element.lifetime !== undefined && <p>寿命: {element.lifetime}</p>}
      {rules > 0 ? (
        <a className="structure-rules" href={itemHref(`elements.${elementId}`)}>
          規則 {rules} 件を見る
        </a>
      ) : (
        <p className="structure-muted">この構成要素の規則はモデルに無い</p>
      )}
      <Items title="種類" items={kinds} />
      <Items title="属性" items={attributes} />
      {children.length > 0 && (
        <section>
          <h3>中の構成要素</h3>
          <ul>
            {children.map(([id, child]) => (
              <li key={id}>
                <button type="button" onClick={() => onSelect(id)}>
                  {child.name}
                </button>
              </li>
            ))}
          </ul>
        </section>
      )}
      {relations.length > 0 && (
        <section>
          <h3>関係</h3>
          <ul>
            {relations.map(([id, relation]) => (
              <RelationItem key={id} {...{ id, relation, model, elementId, onSelect }} />
            ))}
          </ul>
        </section>
      )}
      <Items title="参照 (モデルの refs)" items={(element.refs ?? []).map((ref) => [refText(ref), ""])} />
      <p className="structure-muted">
        出典: {model.module.file.split("/").at(-1)} {sourceText(element.source)}
      </p>
    </div>
  );
}
