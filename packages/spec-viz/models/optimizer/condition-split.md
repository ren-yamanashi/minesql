---
from:
  - 009_optimizer/optimizer.md#条件の分離
  - 009_optimizer/optimizer.md#MySQL の設計の要点
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 260}}}%%
    A["結合順序が決まった後、<br/>WHERE と ON の条件を<br/>1 つずつ見る"] --> B{"1 つのテーブルだけの<br/>条件か"}
    B -- "はい" --> D["そのテーブルの段に付ける<br/>(行を読んだ直後に評価する)"]
    B -- "いいえ" --> E["関係するテーブルのうち、<br/>最後に現れるテーブルの段に付ける"]
    D --> F{"その段の等値検索や<br/>範囲走査に使った条件か"}
    E --> F
    F -- "はい" --> G["段の条件から外す<br/>(インデックスで絞れている)"]
    F -- "いいえ" --> H["段の条件として残す"]
```
