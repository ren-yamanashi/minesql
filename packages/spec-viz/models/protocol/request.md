---
from:
  - 001_protocol/x_protocol.md#リクエストとレスポンスの対応付け
---

```yaml
timeline:
  participants: [クライアント, サーバー]
  flows:
    - title: classic protocol
      messages:
        - { from: クライアント, to: サーバー, text: コマンド 1, at: 0 }
        - { from: サーバー, to: クライアント, text: レスポンス 1, at: 1 }
        - { from: クライアント, to: サーバー, text: コマンド 2, at: 2 }
        - { from: サーバー, to: クライアント, text: レスポンス 2, at: 3 }
      notes:
        - { at: 2, text: レスポンスを受け取ってから次のコマンドを送る (往復の待ち) }
    - title: X Protocol
      messages:
        - { from: クライアント, to: サーバー, text: 1 つ目のリクエスト (StmtExecute), at: 0 }
        - { from: クライアント, to: サーバー, text: 2 つ目のリクエスト (StmtExecute、レスポンスを待たない), at: 0.5 }
        - { from: サーバー, to: クライアント, text: 1 つ目のレスポンス, at: 1 }
        - { from: サーバー, to: クライアント, text: 1 つ目の最後に来るメッセージ (StmtExecuteOk か Error), at: 1.5 }
        - { from: サーバー, to: クライアント, text: 2 つ目のレスポンス, at: 2 }
        - { from: サーバー, to: クライアント, text: 2 つ目の最後に来るメッセージ (StmtExecuteOk か Error), at: 2.5 }
      notes:
        - { at: 1.25, text: レスポンスはリクエストの順に返る }
        - { at: 2.75, text: 最後に来るメッセージで、レスポンスをリクエストごとに区切れる }
```
