---
from:
  - 011_storage/010_recovery/recovery.md#redo ログの適用
at: ストレージエンジンは、チェックポイントの LSN から redo ログを読む
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 260}}}%%
    S["ファイルヘッダーの 2 つの<br/>チェックポイントの欄を、<br/>1 つずつ読む"] --> A{"欄のチェックサムが合うか"}
    A -- "いいえ" --> X["その欄は使わない"]
    A -- "はい" --> B{"欄の LSN が 0 か"}
    B -- "はい" --> X
    B -- "いいえ" --> C["その欄を候補にする"]
    C --> D["候補のうち LSN の大きい方の欄の、<br/>チェックポイントの LSN から<br/>redo ログを読む"]
```
