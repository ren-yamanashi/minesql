---
from:
  - 004_session/internal_session.md#実行コンテキスト
  - 004_session/internal_session.md#診断領域 (Diagnostics Area)
---

```mermaid
classDiagram
    direction LR
    class 内部セッション
    class 実行コンテキスト
    class 実行ユーザー {
        名前
        グローバル権限
    }
    class デフォルトスキーマ
    class トランザクションの状態 {
        なし / 進行中
        WITH CONSISTENT SNAPSHOT で始めたかどうか
    }
    class 取得したメタデータロック {
        テーブルとスキーマのロックの一覧
    }
    class 診断領域 {
        エラー: 最大 1 つ
        警告: 並び
    }
    class kill要求["kill の要求"] {
        種類: KILL CONNECTION だけ
    }
    内部セッション *-- 実行コンテキスト : 持つ
    実行コンテキスト *-- 実行ユーザー
    実行コンテキスト *-- デフォルトスキーマ
    実行コンテキスト *-- トランザクションの状態
    実行コンテキスト *-- 取得したメタデータロック
    実行コンテキスト *-- "1" 診断領域
    実行コンテキスト *-- kill要求
```
