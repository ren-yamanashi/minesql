---
from:
  - 003_dispatcher/command_dispatcher.md#構成要素
---

```mermaid
classDiagram
    class セッション
    class ディスパッチャ
    class リクエストハンドラ
    class ExpectStack["Expect スタック"]
    class デリゲート
    セッション *-- ディスパッチャ
    セッション *-- リクエストハンドラ : 種別ごとに持つ
    セッション *-- ExpectStack
    セッション *-- デリゲート : ステートメントを 1 つ実行するたびに作られる
```
