---
from:
  - 008_prepare/prepare.md#クエリブロックのプリペアの順序
  - 008_prepare/prepare.md#処理の流れ
---

```yaml
links:
  left:
    title: MySQL
    items:
      - テーブルの設定
      - 派生表とビューの解決
      - "`*` の展開"
      - select list
      - 条件 (ON と WHERE)
      - GROUP BY
      - HAVING
      - ORDER BY
      - LIMIT
      - 恒久的な変換 (サブクエリの変換、結合の単純化)
  right:
    title: MineSQL (Main flow)
    items:
      - 権限の検査
      - FROM のテーブルを解決する
      - 名前解決コンテキストを作る
      - "* を展開する"
      - select list の式を解決し、型を決める
      - JOIN の ON と WHERE を解決し、型を決める
      - ORDER BY を解決する
      - LIMIT を解決する
      - 結合の単純化
      - 解決済みの印を付けて戻る
  lines:
    - { left: "`*` の展開", right: "* を展開する" }
    - { left: select list, right: select list の式を解決し、型を決める }
    - { left: 条件 (ON と WHERE), right: JOIN の ON と WHERE を解決し、型を決める }
    - { left: ORDER BY, right: ORDER BY を解決する }
    - { left: LIMIT, right: LIMIT を解決する }
    - { left: 恒久的な変換 (サブクエリの変換、結合の単純化), right: 結合の単純化 }
```
