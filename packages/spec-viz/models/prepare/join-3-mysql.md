---
from:
  - 008_prepare/prepare.md#結合の単純化
drawing: tree
---

```mermaid
flowchart TD
    simplify["結合の単純化"] --> outer["外部結合を内部結合に変える"]
    simplify --> on["内部結合の ON 条件を WHERE に移す"]
    simplify --> nest["不要な入れ子を除く"]
    simplify --> dep["テーブル間の依存関係を計算する"]
```
