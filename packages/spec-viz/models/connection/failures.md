---
from:
  - 002_connection/authentication.md#処理の流れ
at: "「失敗」の分岐"
states:
  f0: 失敗 0 回
  f1: 失敗 1 回
  f2: 失敗 2 回
  aborted: 認証を打ち切り、接続を閉じる
  ready: コマンド受付中
---

```mermaid
stateDiagram-v2
    [*] --> f0: セッションの開始
    f0 --> f1: 認証の失敗 (Error は ERROR)
    f1 --> f2: 認証の失敗 (Error は ERROR)
    f2 --> aborted: 認証の失敗 (Error は FATAL)
    f0 --> ready: 認証の成功
    f1 --> ready: 認証の成功
    f2 --> ready: 認証の成功
```
