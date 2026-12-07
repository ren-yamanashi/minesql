---
from:
  - 005_parser/sql_parser.md#式のノード
---

```yaml
links:
  left:
    title: 書いた式
    items:
      - "`a IN (x)`"
      - "`a NOT IN (x)`"
      - "`a AND b AND c`"
      - "`WHERE c`"
      - "`NOT (a = 1 AND b < 2)`"
      - "`NOT c`"
      - "`(a IS TRUE) IS FALSE`"
  right:
    title: 作るノードの形
    items:
      - "`a = x`"
      - "`a <> x`"
      - 子を 3 つ持つ 1 つの AND のノード
      - "`WHERE 0 <> c`"
      - "`a <> 1 OR b >= 2`"
      - "`0 = c`"
      - "`a IS NOT TRUE`"
  lines:
    - left: "`a IN (x)`"
      right: "`a = x`"
      label: 値を 1 つだけ並べた IN は
    - left: "`a NOT IN (x)`"
      right: "`a <> x`"
    - left: "`a AND b AND c`"
      right: 子を 3 つ持つ 1 つの AND のノード
      label: 同じ演算子が続く AND と OR は
    - left: "`WHERE c`"
      right: "`WHERE 0 <> c`"
      label: 真偽を返さない式
    - left: "`NOT (a = 1 AND b < 2)`"
      right: "`a <> 1 OR b >= 2`"
      label: NOT のノードを作るときは
    - left: "`NOT c`"
      right: "`0 = c`"
    - left: "`(a IS TRUE) IS FALSE`"
      right: "`a IS NOT TRUE`"
      label: 真偽の判定のノードを作るときは
```
