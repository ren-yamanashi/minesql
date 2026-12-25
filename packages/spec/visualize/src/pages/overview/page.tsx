import { btreeModel } from "../../model/model";
import { href, useRoute } from "../../route/route";
import { pages } from "../../shell/pages";
import { useVariant, VariantSwitch, type Variant } from "../../variant/variant";
import { dutiesOf } from "./duties";
import { DutyDetail } from "./duty-detail";
import { DutyList, type Amount } from "./duty-list";
import { btreeItems } from "./item/items";
import { linesText } from "./item/item-text";
import { meta } from "./meta";
import "./overview.css";

const { module, references, excluded } = btreeModel;
const duties = dutiesOf(btreeItems);

const amounts: readonly Variant<Amount>[] = [
  { name: "sentences", label: "名前と 1 文 (押すと細部が開く)" },
  { name: "names", label: "名前だけ (押すと右に出る)" },
  { name: "all", label: "全部を開いておく" },
];

function Guide() {
  return (
    <aside className="overview-guide">
      <h2>知りたいことから、ページを選ぶ</h2>
      <ul>
        {pages
          .filter((page) => page.name !== "overview")
          .map((page) => (
            <li key={page.name}>
              <a href={href(page.name)}>
                <span className="overview-guide-question">{page.question}</span>
                <span className="overview-guide-title">「{page.title}」のページを開く →</span>
              </a>
            </li>
          ))}
      </ul>
    </aside>
  );
}

function Appendix() {
  return (
    <div className="overview-appendix">
      <section>
        <h2>このモデルに入れていないもの</h2>
        <ul>
          {Object.entries(excluded).map(([id, item]) => (
            <li key={id}>
              {"part" in item && <>{item.part}: </>}
              {item.reason}
              <span className="overview-source">仕様書の {linesText(item.lines)} 行目</span>
            </li>
          ))}
        </ul>
      </section>
      <section>
        <h2>参考資料</h2>
        <ul>
          {Object.entries(references).map(([id, item]) => (
            <li key={id}>
              <a href={item.url} target="_blank" rel="noreferrer">
                {item.title}
              </a>
            </li>
          ))}
        </ul>
      </section>
    </div>
  );
}

export default function OverviewPage() {
  const amount = useVariant(amounts);
  const opened = useRoute().params.get("responsibility");
  const selected = [...duties.does, ...duties.others, ...duties.none].find((duty) => duty.id === opened);
  return (
    <div className="overview">
      <header className="overview-header">
        <h1>{meta.question}</h1>
        <p>{module.summary}</p>
      </header>
      <VariantSwitch title="最初に見せる量" variants={amounts} />
      <div className="overview-body">
        <div className="overview-scope" data-amount={amount}>
          <section className="overview-does">
            <h2>
              {module.name} が担うこと <small>{duties.does.length} 件</small>
            </h2>
            <DutyList duties={duties.does} amount={amount} opened={opened} />
          </section>
          <div className="overview-not">
            <section>
              <h2>
                担わないこと: ほかのモジュールが担う <small>{duties.others.length} 件</small>
              </h2>
              <DutyList duties={duties.others} amount={amount} opened={opened} />
            </section>
            <section>
              <h2>
                担わないこと: 担うモジュールの記載がない <small>{duties.none.length} 件</small>
              </h2>
              <DutyList duties={duties.none} amount={amount} opened={opened} />
            </section>
          </div>
          {amount === "names" && (
            <section className="overview-selected">
              {selected === undefined ? (
                <p>名前を押すと、内容と、関係する項目へのリンクがここに出る</p>
              ) : (
                <>
                  <h2>{selected.name}</h2>
                  {selected.text !== undefined && <p>{selected.text}</p>}
                  <DutyDetail duty={selected} />
                </>
              )}
            </section>
          )}
        </div>
        <Guide />
      </div>
      <Appendix />
    </div>
  );
}
