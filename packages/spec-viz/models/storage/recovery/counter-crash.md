---
from:
  - 011_storage/010_recovery/recovery.md#動的メタデータの控え
at: "例: クラッシュの後に開いたテーブルのカウンタ"
---

```mermaid
sequenceDiagram
    participant D as テーブルの定義のエンジン固有の情報
    participant E as ストレージエンジン
    participant R as redo ログ
    participant C as クラッシュリカバリ
    participant K as 控え
    Note over D: 値は 10
    E->>R: 挿入で 15 までを振り、15 を書く
    Note over D,K: クラッシュする
    C->>R: 15 を読む
    C->>K: 15 を書く
    E->>D: テーブルを開き、10 を保った最大値とする
    E->>K: 控えの 15 を読み、15 を保った最大値とする
    Note over E: 次に振る値は 16
```
