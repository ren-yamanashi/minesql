---
from:
  - 009_optimizer/optimizer.md#コストモデル
  - 009_optimizer/optimizer.md#最適化のスイッチ
at: 条件のフィルタ率は、インデックスで絞れない条件が
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 240}}}%%
    A{"condition_fanout_filter<br/>が off か"} -- "はい" --> ONE["フィルタ率を 1 にする"]
    A -- "いいえ" --> B{"結合バッファを使う段か"}
    B -- "はい" --> CALC["フィルタ率を計算する"]
    B -- "いいえ" --> C{"最後の段でない段か"}
    C -- "はい" --> CALC
    C -- "いいえ" --> D{"ORDER BY と LIMIT が<br/>ある SELECT の段か"}
    D -- "はい" --> CALC
    D -- "いいえ" --> ONE
```
