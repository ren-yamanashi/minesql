---
from:
  - 003_dispatcher/command_dispatcher.md#構成要素
---

```mermaid
classDiagram
    class セッション
    class ディスパッチャ {
        事前判定()
        事後判定()
    }
    class リクエストハンドラ
    class ExpectStack["Expect スタック"]
    class ExpectBlock["Expect ブロック"] {
        条件: no_error を持つかどうか
        失敗状態かどうか
    }
    class デリゲート
    セッション *-- ディスパッチャ
    セッション *-- リクエストハンドラ : 種別ごとに持つ
    セッション *-- ExpectStack
    セッション *-- デリゲート : ステートメントを 1 つ実行するたびに作られる
    ExpectStack o-- ExpectBlock : 入れ子の順に積む
```
