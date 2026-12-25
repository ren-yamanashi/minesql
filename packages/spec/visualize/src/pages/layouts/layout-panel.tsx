import { layoutModel, type Layout } from "./layout-model";
import { ReferenceList, SourceLines } from "./reference-list";
import { referencesFrom, referencesTo } from "./references";

/** What is known about the layout as a whole, shown while no field is selected. */
export function LayoutPanel({ id, layout }: { id: string; layout: Layout }) {
  const uses = referencesFrom(layoutModel, id);
  return (
    <aside className="layouts-panel">
      <p className="layouts-hint">欄を押すと、その欄の説明と、関係する規則が出ます</p>
      <p className="layouts-panel-kind">配置全体</p>
      <h3>{layout.name}</h3>
      <ReferenceList subject="この配置" references={referencesTo(layoutModel, id)} />
      {uses.length > 0 && (
        <details>
          <summary>この配置の説明に出てくる項目 ({uses.length})</summary>
          <ul>
            {uses.map((reference) => (
              <li key={`${reference.collection}${reference.text}`}>
                {reference.href === undefined ? reference.text : <a href={reference.href}>{reference.text}</a>}
              </li>
            ))}
          </ul>
        </details>
      )}
      <SourceLines file={layoutModel.module.file} source={layout.source} />
    </aside>
  );
}
