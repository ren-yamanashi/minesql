---
from:
  - 002_connection/connection_handler.md#セッション (Session)
  - 002_connection/connection_handler.md#接続とセッションの状態遷移
states:
  ready: コマンド受付中
  closing: 終了中
---

```mermaid
stateDiagram-v2
    [*] --> authenticating: 接続の受付
    authenticating --> ready: 認証の成功
    authenticating --> closing: 接続を閉じる / タイムアウト / kill / シャットダウン / 致命的エラー
    ready --> closing: セッションを閉じる / リセットする (keep_open なし) / 接続を閉じる / タイムアウト / kill / シャットダウン / 致命的エラー
    closing --> [*]
```
