import type { StructureModel } from "./structure-model";

type Props = { model: StructureModel; ids: string[]; onSelect: (elementId: string) => void };

export function Unrelated({ model, ids, onSelect }: Props) {
  if (ids.length === 0) return null;
  return (
    <aside className="structure-unrelated">
      <h2>関係がモデルに無いモジュール</h2>
      <p className="structure-muted">
        B+Tree の境界にあるが、どちらがどちらを使うかがモデルに書かれていないので、線を引けない
      </p>
      <ul>
        {ids.map((id) => (
          <li key={id}>
            <button type="button" onClick={() => onSelect(id)}>
              <b>{model.elements[id].name}</b>
              <span>{model.elements[id].summary ?? "要約もモデルに無い"}</span>
            </button>
          </li>
        ))}
      </ul>
    </aside>
  );
}
