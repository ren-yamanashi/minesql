import { useVariant, VariantSwitch, type Variant } from "../../variant/variant";
import { bandOf } from "./band";
import { EntryList } from "./entry-list";
import { EntryMap } from "./entry-map";
import { layoutModel } from "./layout-model";
import { Legend } from "./legend";
import { mapOf } from "./map";
import { holdings, nestings } from "./view";

const variants: Variant<"map" | "list">[] = [
  { name: "map", label: "拡大図" },
  { name: "list", label: "字下げの一覧" },
];

const nodes = mapOf(layoutModel, nestings, holdings);
const kinds = new Set(
  Object.values(layoutModel.layouts).flatMap((layout) => bandOf(layout).cells.map((cell) => cell.kind)),
);

export function Entry() {
  const variant = useVariant(variants, "entry");
  return (
    <>
      <header className="layouts-head">
        <h1>バイト配置の入れ子の図: {layoutModel.module.name}</h1>
        <p className="layouts-question">どの配置が、どの配置のどの欄の中にあるか。配置を押すと、欄の長さと意味が出る</p>
      </header>
      {variant === "map" ? <EntryMap nodes={nodes} /> : <EntryList nodes={nodes} />}
      <Legend
        kinds={kinds}
        conditional={false}
        notes={
          variant === "map"
            ? [
                "水色の台形: 上の欄の中身を下に拡大した (「規則の 1 つの場合」は、欄を定める規則が挙げる場合の 1 つだけ)",
                "破線: 構成要素が別の構成要素を持つ",
                "帯の幅は目安で、長さの比ではない",
              ]
            : ["字下げ: 上の配置の中にある", "帯の幅は目安で、長さの比ではない"]
        }
      />
      <div className="layouts-variants">
        <VariantSwitch title="入口の描き方" variants={variants} param="entry" />
      </div>
    </>
  );
}
