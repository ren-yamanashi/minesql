---
from:
  - 002_connection/connection_handler.md#サーバー (Server)
  - 002_connection/connection_handler.md#接続 (Client)
  - 002_connection/connection_handler.md#セッション (Session)
---

```mermaid
classDiagram
    class サーバー {
        接続の一覧
        稼働状態
        接続を受け入れるかどうかを決める()
    }
    class 接続 {
        接続の状態
        フレームを読み書きする()
        認証前のメッセージを処理する()
    }
    class セッション {
        セッションの状態
        どの種類の Notice を送るかの設定
        認証を進める()
        認証後のコマンドをコマンドディスパッチャに渡す()
    }
    class 内部セッション
    サーバー "1" o-- "0..*" 接続 : 受け入れた接続を一覧に持つ
    接続 "1" *-- "1" セッション : 持つ (閉じられたら新しく作る)
    セッション "1" *-- "1" 内部セッション : 開始時に開き、終了時に閉じる
```
