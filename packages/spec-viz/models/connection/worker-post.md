---
from:
  - 002_connection/reference/connection_handler_spec.md#ワーカースレッドプール
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 260}}}%%
    P["接続の処理をタスクとして投入する"] --> D{"実行中 + 待機中の<br/>タスク数 >=<br/>スレッド数か"}
    D -- "はい" --> N["新しいスレッドを作る"]
    N --> K["タスクをキューに入れる"]
    D -- "いいえ" --> K
```
