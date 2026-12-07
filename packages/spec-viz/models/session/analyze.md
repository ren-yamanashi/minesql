---
from:
  - 004_session/internal_session.md#SQL コマンドのプリペアと実行
at: ヒストグラムの指定がないときは
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 220}}}%%
    subgraph T["テーブルごとに次の順に進む"]
        A["ストレージエンジンに、<br/>テーブルの統計を<br/>計算し直させる"] --> H{"AUTO UPDATE の<br/>ヒストグラムがあるか"}
        H -- "はい" --> R["同じバケットの数で<br/>作り直して保存する"]
        H -- "いいえ" --> C["コミットする"]
        R --> RK{"作り直しに成功したか"}
        RK -- "はい" --> C
        RK -- "いいえ" --> RB["ロールバックする"]
        C --> OK["status と OK の行を返す"]
    end
```
