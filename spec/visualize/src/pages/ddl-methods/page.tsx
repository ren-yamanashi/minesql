import { hrefWith, useRoute } from "../../route/route";
import { places } from "../ddl-questions/places";
import "../questions/questions.css";
import { RuleText } from "../questions/rule-text";
import { ChangeDetails } from "./change-details";
import { changes } from "./changes";
import { LockTable } from "./lock-table";
import { meta } from "./meta";
import { MethodTable } from "./method-table";
import "./methods.css";

/** What the table of LOCK does not say alone. */
const LOCK_RULES = ["lock-clause", "allowed-operations", "lock-error", "lock-with-instant", "inplace-without-writes"];

/** The way of each change of an ALTER TABLE as one table, with the chosen change in detail beside it. */
export default function DdlMethodsPage() {
  const route = useRoute();
  const chosen = changes.find(({ id }) => id === route.params.get("change")) ?? changes[0];
  return (
    <div className="questions ddl-methods">
      <h1>{meta.question}</h1>
      <div className="ddl-methods-columns">
        <div>
          <p>
            表は、1 つの ALTER TABLE で 1 種類の変更だけをし、方式を ALGORITHM
            で指定しない場合。テーブルには行がある。表の行を押すと、その変更の図と規則が右に出る
          </p>
          <MethodTable chosen={chosen} hrefOf={(id) => hrefWith(route, { change: id })} />
          <h2>1 つの ALTER TABLE に変更が複数ある場合</h2>
          <RuleText id="instant-whole-statement" rules={places.rules} />
          <RuleText id="whole-statement-method" rules={places.rules} />
          <h2>他のトランザクションに許す操作</h2>
          <p>
            ALTER TABLE の間に、他のトランザクションがテーブルを読み書きできるかは、方式で決まり、LOCK
            で狭められる。指定が及ぶのは、COPY が行をコピーする間と、INPLACE の本体の段の間。INSTANT
            では、許さない操作を、定義を書き換える前から止める
          </p>
          <LockTable />
          {LOCK_RULES.map((id) => (
            <RuleText key={id} id={id} rules={places.rules} />
          ))}
        </div>
        <ChangeDetails change={chosen} />
      </div>
    </div>
  );
}
