---
from:
  - 008_prepare/type_rules.md#文字列と数値の変換
at: "`VARBINARY` の値を `VARCHAR`"
---

| 代入                                    | 起きたこと                                 | 警告                               |
| --------------------------------------- | ------------------------------------------ | ---------------------------------- |
| 文字列を `INT` のカラムに               | 数値として読める部分がない (値を 0 にする) | ER_TRUNCATED_WRONG_VALUE_FOR_FIELD |
| 文字列を `INT` のカラムに               | 読めない文字が残る                         | WARN_DATA_TRUNCATED                |
| 文字列を `INT` のカラムに               | 範囲を超える (範囲の端の値にする)          | ER_WARN_DATA_OUT_OF_RANGE          |
| 浮動小数点を `VARCHAR` のカラムに       | 幅に収まらない                             | ER_DATA_TOO_LONG                   |
| `VARBINARY` の値を `VARCHAR` のカラムに | utf8mb4 として正しくない並びがある         | ER_TRUNCATED_WRONG_VALUE_FOR_FIELD |
