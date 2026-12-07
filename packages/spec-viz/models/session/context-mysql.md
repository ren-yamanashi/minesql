---
from:
  - 004_session/internal_session.md#実行コンテキストが持つもの
---

```yaml
links:
  left:
    title: MySQL の実行コンテキスト (THD)
    items:
      - 実行ユーザー (セキュリティコンテキスト)
      - デフォルトスキーマ
      - トランザクションの状態
      - 診断領域
      - kill の状態
      - セッション変数
      - ユーザー変数
      - 一時テーブル
      - ストアドプログラムの実行状態
  right:
    title: MineSQL の実行コンテキスト
    items:
      - 実行ユーザー (セキュリティコンテキスト)
      - デフォルトスキーマ
      - トランザクションの状態
      - 診断領域
      - kill の状態
  lines:
    - { left: 実行ユーザー (セキュリティコンテキスト), right: 実行ユーザー (セキュリティコンテキスト) }
    - { left: デフォルトスキーマ, right: デフォルトスキーマ }
    - { left: トランザクションの状態, right: トランザクションの状態 }
    - { left: 診断領域, right: 診断領域 }
    - { left: kill の状態, right: kill の状態 }
```
