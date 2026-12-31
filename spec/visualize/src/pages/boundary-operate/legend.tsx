import "./legend.css";

/** Every color and every faint form of the picture. */
export function Legend() {
  return (
    <ul className="operate-legend boundary-legend">
      <li className="is-asker">この時点で、ストレージエンジンに要求した部品</li>
      <li className="is-focused">この時点で見る場所</li>
      <li className="is-read">この時点で、B+Tree から読んだレコード</li>
      <li className="is-cursor">カーソルの位置</li>
      <li className="is-locked">行ロックを取ったレコード</li>
      <li className="is-beyond">範囲の外のレコードと行 (薄い文字)</li>
      <li className="is-outside">サーバーが、範囲の終わりを越えていると判定した行</li>
      <li className="is-end">行が返らず、エラーが返った</li>
      <li className="is-free">行を溜められる、空いた場所</li>
      <li className="is-note">境界の矢印の薄い文字は、操作が返しうるもののうち、この時点では返らなかった方</li>
      <li className="is-note">ほかの薄い文字は、項目の名前か、無いもの</li>
    </ul>
  );
}
