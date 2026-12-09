---
from:
  - 002_connection/connection_handler.md#構成要素
  - 002_connection/connection_handler.md#サーバー (Server)
  - 002_connection/connection_handler.md#接続 (Client)
  - 002_connection/connection_handler.md#セッション (Session)
---

```mermaid
classDiagram
    class サーバー
    class 接続
    class セッション
    class 内部セッション
    サーバー "1" o-- "0..*" 接続 : 受け入れた接続を一覧に持つ
    接続 "1" *-- "1" セッション : 持つ (閉じられたら新しく作る)
    セッション "1" *-- "1" 内部セッション : 開始時に開き、終了時に閉じる
```
