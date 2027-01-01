import type { Difference } from "../buffer-questions/tables";
import { places } from "../ddl-questions/places";
import { inMySQLOf } from "../rules/model";

const { ruleOf } = places.rules;

function inMySQL(id: string, part: string): string {
  const rule = ruleOf(id);
  if (rule === undefined) throw new Error(`no rule: ${id}`);
  return inMySQLOf(rule, part);
}

export const LARGER_ROW = inMySQL("instant-fallback", "cases.5");
export const MATCHING_TYPES: Difference = {
  item: "外部キーのカラムと参照先のカラムの型が合う条件",
  mysql: inMySQL("matching-types", "statement"),
  minesql: "型の種類が同じなら合う",
};
export const MATCHING_TYPES_SHORT =
  "型の種類が同じでも、文字セットか照合順序が違う文字列の型と、大きさか符号の有無が違う整数の型を、合わない型とする";
export const NO_PROMOTION = "主キーを必須にするので、UNIQUE キーは主キーに昇格しない";
export const NOT_HAD = "この変更を持たない";
