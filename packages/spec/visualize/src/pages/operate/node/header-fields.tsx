import type { NodePage } from "./node-page";

const DIRECTIONS = { left: "左", right: "右", none: "方向なし" };

const fieldsOf = (page: NodePage): [string, string][] => [
  ["レコード数", String(page.count)],
  ["最後の挿入位置", page.lastInsert === undefined ? "無し" : String(page.lastInsert)],
  ["挿入の方向", DIRECTIONS[page.direction]],
  ["同じ方向の挿入数", String(page.sameDirection)],
  ["削除済みの合計", `レコード ${page.garbage} 個分`],
  ["ページの変更回数", String(page.modified)],
];

export function HeaderFields({ page, before }: { page: NodePage; before: NodePage }) {
  const old = new Map(fieldsOf(before));
  return (
    <dl className="node-fields">
      {fieldsOf(page).map(([name, value]) => (
        <div key={name} className={old.get(name) === value ? undefined : "is-changed"}>
          <dt>{name}</dt>
          <dd>{value}</dd>
        </div>
      ))}
    </dl>
  );
}
