---
from:
  - 004_session/internal_session.md#処理の流れ
  - 004_session/internal_session.md#実行コンテキスト
  - 004_session/internal_session.md#実行コンテキストが持つもの
at: kill の要求があれば
---

```mermaid
sequenceDiagram
    participant K as 他の接続 (KILL や管理コマンド)
    participant X as 対象の実行コンテキスト
    participant T as 対象の内部セッション
    K->>X: kill の要求を立てる
    T->>X: 確認点 (行を読むたび、行を送るたび) で kill の要求を確認する
    T->>T: 実行中の処理を中断する
```
