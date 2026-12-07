---
from:
  - 006_dictionary/data_dictionary.md#メタデータロック
---

```mermaid
sequenceDiagram
    participant A as DML のセッション
    participant L as テーブルのメタデータロック
    participant D as DDL のセッション
    participant B as 後から来た DML のセッション
    A->>L: テーブルを開くときに共有ロックを取る (長いトランザクションの間持ち続ける)
    D->>L: 排他ロックを要求する (DML のセッションの共有ロックを待つ)
    B->>L: 共有ロックを要求する (待っている DDL の排他の要求を待つ)
    A->>L: トランザクションの終わり (コミット、ロールバック、暗黙のコミット) で共有ロックを解放する
    L-->>D: 排他ロック
    D->>L: トランザクションの終わりに排他ロックを解放する
    L-->>B: 共有ロック
```
