---
from:
  - 007_acl/acl.md#グローバル権限
  - 007_acl/acl.md#構成要素
at: MineSQL 特有の仕様
---

```mermaid
sequenceDiagram
    participant G as GRANT / REVOKE の実行
    participant U as minesql.user
    participant S1 as 接続中のセッション
    participant S2 as 次の接続のセッション
    U->>S1: 認証の成功時に、照合で読んだ行の権限を実行ユーザーに写す
    G->>U: 行の権限のフラグを更新する
    Note over S1: 実行ユーザーは変わらない
    U->>S2: 認証の成功時に、照合で読んだ行の権限を実行ユーザーに写す
```
