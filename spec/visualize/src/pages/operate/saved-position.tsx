import type { SavedPosition } from "./simulate/trace";
import type { Tree } from "./tree";
import "./saved-position.css";

type Props = { saved: SavedPosition; tree: Tree };

/** What the persistent cursor keeps, with the modify count that the page has now beside the saved one. */
export function SavedPositionView({ saved: { node, page, before, modified }, tree }: Props) {
  const now = tree.nodes.find(({ id, level }) => id === node && level === 0)?.modified;
  return (
    <dl className="operate-saved">
      <div className="is-title">永続カーソルが保存した位置</div>
      <div>
        <dt>レコードのキー</dt>
        <dd>{before}</dd>
      </div>
      <div>
        <dt>レコードとの関係</dt>
        <dd>前</dd>
      </div>
      <div>
        <dt>ブロック</dt>
        <dd>ページ {page} を置くブロック</dd>
      </div>
      <div className={now === modified ? undefined : "is-different"}>
        <dt>ページの変更回数</dt>
        <dd>
          {modified} <span>{now === undefined ? "(ページは解放された)" : `(今は ${now})`}</span>
        </dd>
      </div>
    </dl>
  );
}
