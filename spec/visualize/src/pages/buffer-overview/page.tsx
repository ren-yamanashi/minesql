import { href } from "../../route/route";
import { BlockDetail } from "../buffer-operate/block-detail";
import { startingPool } from "../buffer-operate/examples";
import { blockOf } from "../buffer-operate/pool";
import type { NameProps } from "../buffer-operate/pool-rows";
import { PoolView } from "../buffer-operate/pool-view";
import { Hint } from "../overview/hint";
import { partTexts } from "./parts";
import "./page.css";

const LABEL = { width: 200, height: 24 };

const hintOf = (name: string) => partTexts[name] !== undefined && <Hint name={name} text={partTexts[name]} />;

/** The name of a part in the picture, with its question mark. */
function HintedName({ name, x, y, isCentered = false }: NameProps) {
  return (
    <foreignObject className="buffer-overview-name" x={isCentered ? x - LABEL.width / 2 : x} y={y - 17} {...LABEL}>
      <div className={isCentered ? "is-centered" : undefined}>
        {name}
        {hintOf(name)}
      </div>
    </foreignObject>
  );
}

const ACTORS = [
  { name: "B+Tree", does: "ページ ID でページを要求する" },
  { name: "ページクリーナー", does: "ダーティーページを背景で書き出す" },
];

export default function BufferOverviewPage() {
  const pool = startingPool;
  const [dirty] = pool.flush;
  return (
    <div className="buffer-overview">
      <ul className="buffer-overview-actors">
        {ACTORS.map(({ name, does }) => (
          <li key={name}>
            <strong>{name}</strong>
            {hintOf(name)}
            <span>{does}</span>
          </li>
        ))}
      </ul>
      <div className="buffer-overview-figure">
        <PoolView pool={pool} Name={HintedName} />
        <BlockDetail block={blockOf(pool, dirty)} isReady={false} hint={hintOf} />
      </div>
      <p className="buffer-overview-next">
        名前の横の ? に、その部品の説明がある。ページを読む・変更する・書き出すときの動きは、
        <a href={href("buffer-operate")}>シミュレーション</a>で見られる
      </p>
    </div>
  );
}
