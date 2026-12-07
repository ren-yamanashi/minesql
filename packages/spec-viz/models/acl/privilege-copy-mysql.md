---
from:
  - 007_acl/acl.md#グローバル権限
  - 007_acl/acl.md#権限テーブルと ACL キャッシュ
---

```mermaid
sequenceDiagram
    participant G as GRANT / REVOKE の実行
    participant K as ACL キャッシュ
    participant S1 as 接続中のセッション
    participant S2 as 次の接続のセッション
    K->>S1: 認証の成功時に、アカウントの権限を実行ユーザーに写す
    Note over S1: 以後の検査は写しを見る
    G->>K: グローバル権限を変える
    Note over S1: 実行ユーザーの権限は変わらない
    K->>S2: 認証の成功時に、変えた後の権限を実行ユーザーに写す
```
