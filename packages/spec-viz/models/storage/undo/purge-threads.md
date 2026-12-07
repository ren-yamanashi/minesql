---
from:
  - 011_storage/006_undo/undo_log.md#パージ
at: コーディネーターは、1 回ごとに使うスレッドの数を
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 260}}}%%
    S["パージの 1 回"] --> A{"History List が<br/>前の回より<br/>長くなっているか"}
    A -- "はい" --> U["設定の数を上限に、<br/>1 本増やす"]
    A -- "いいえ" --> B{"前の回から<br/>サーバーに<br/>処理があったか"}
    B -- "はい" --> D["1 本を下限に、<br/>1 本減らす"]
    B -- "いいえ" --> K["変えない"]
```
