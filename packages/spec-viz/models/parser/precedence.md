---
from:
  - 005_parser/reference/sql_parser_spec.md#演算子の優先順位
---

| MySQL の宣言                                                                   | MineSQL                   | 備考                                                                                                         |
| ------------------------------------------------------------------------------ | ------------------------- | ------------------------------------------------------------------------------------------------------------ |
| `%right UNIQUE_SYM KEY_SYM`                                                    | 採用                      | カラム属性の `UNIQUE KEY` を `UNIQUE` と `KEY` の 2 属性より優先させる                                       |
| `%left CONDITIONLESS_JOIN`                                                     | 採用                      | 条件のない JOIN の還元を、後続の `ON` を見るまで遅らせる擬似トークン                                         |
| `%left JOIN_SYM INNER_SYM CROSS STRAIGHT_JOIN NATURAL LEFT RIGHT ON_SYM USING` | 一部                      | `JOIN` `INNER` `CROSS` `ON` を採用し、`STRAIGHT_JOIN` `NATURAL` `USING` (B)、`LEFT` `RIGHT` (A) を外す       |
| `%left SET_VAR`                                                                | 採用 (擬似トークンとして) | `:=` は持たないが、式の階層の単位規則 (`expr: bool_pri %prec SET_VAR` など) がこの段を使うため、段だけを残す |
| `%left OR_SYM OR2_SYM`                                                         | 一部                      | `OR` を採用し、`OR2_SYM` (`\|\|` を OR と読む挙動) を外す (C)                                                |
| `%left XOR`                                                                    | 採用                      |                                                                                                              |
| `%left AND_SYM AND_AND_SYM`                                                    | 一部                      | `AND` を採用し、`&&` を外す (C)                                                                              |
| `%left BETWEEN_SYM CASE_SYM WHEN_SYM THEN_SYM ELSE`                            | 採用                      |                                                                                                              |
| `%left EQ EQUAL_SYM GE GT_SYM LE LT NE IS LIKE REGEXP IN_SYM`                  | 一部                      | `<=>` (`EQUAL_SYM`、A) と `REGEXP` (B) を外す                                                                |
| `%left '\|'`                                                                   | 採用                      |                                                                                                              |
| `%left '&'`                                                                    | 採用                      |                                                                                                              |
| `%left SHIFT_LEFT SHIFT_RIGHT`                                                 | 採用                      |                                                                                                              |
| `%left '-' '+'`                                                                | 採用                      |                                                                                                              |
| `%left '*' '/' '%' DIV_SYM MOD_SYM`                                            | 採用                      |                                                                                                              |
| `%left '^'`                                                                    | 採用                      |                                                                                                              |
| `%left NEG '~'`                                                                | 採用                      | 単項マイナスとプラスが `%prec NEG` で借りる段                                                                |
| `%right NOT_SYM NOT2_SYM`                                                      | 一部                      | `NOT` を採用し、`NOT2_SYM` (`!`、および `HIGH_NOT_PRECEDENCE` での `NOT`) を外す (C、E)                      |
