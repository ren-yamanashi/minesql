---
from:
  - 011_storage/006_undo/undo_log.md#undo ログ
  - 011_storage/006_undo/undo_log.md#行の変更
  - 011_storage/006_undo/undo_log.md#MySQL の設計の要点
at: トランザクションの終わりに
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 260}}}%%
    S["トランザクションの<br/>終わり"] --> A{"undo ログが<br/>1 ページに収まり、<br/>使用量がページの<br/>3/4 未満か"}
    A -- "はい" --> C["次の<br/>トランザクションの<br/>ために取っておく"]
    A -- "いいえ" --> K{"挿入 undo ログか"}
    K -- "はい" --> F["解放する"]
    K -- "いいえ" --> P["パージを待つ"]
```
