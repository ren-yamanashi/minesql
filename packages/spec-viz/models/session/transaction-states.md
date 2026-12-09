---
from:
  - 004_session/internal_session.md#実行コンテキスト
  - 004_session/internal_session.md#担わないこと
  - 004_session/internal_session.md#担うこと
  - 004_session/internal_session.md#SQL コマンドのプリペアと実行
  - 004_session/internal_session.md#処理の流れ
  - 004_session/internal_session.md#セッションのリセット
states:
  none: なし
  active: 進行中
at: トランザクションの状態は「なし」「進行中」の 2 つ
---

```mermaid
stateDiagram-v2
    [*] --> none: セッションの開始
    none --> active: BEGIN / START TRANSACTION
    active --> active: BEGIN / START TRANSACTION (前でコミットしてから始める)
    active --> none: トランザクション制御で確定する・取り消す / 暗黙のコミット / セッションのリセットでロールバックする
```
