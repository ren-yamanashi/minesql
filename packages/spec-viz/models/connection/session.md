---
from:
  - 002_connection/connection_handler.md#セッション (Session)
---

```mermaid
classDiagram
    class セッション {
        セッションの状態
        どの種類の Notice を送るかの設定
        認証を進める()
        認証後のコマンドをコマンドディスパッチャに渡す()
    }
```
