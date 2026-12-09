---
from:
  - 006_dictionary/data_dictionary.md#メタデータロック
at: テーブルを開いてヒストグラムを読むセッションは
---

```mermaid
sequenceDiagram
    participant A as ALTER TABLE のセッション
    participant L as メタデータロック
    participant B as ヒストグラムを作るセッション
    A->>L: テーブルの昇格できる共有ロックを取る
    A->>L: テーブルを開き、全カラムのカラムの統計の共有ロックを取る
    B->>L: ANALYZE TABLE ... UPDATE HISTOGRAM で、テーブルの共有ロックを取る
    B->>L: 全カラムのカラムの統計の排他ロックを要求する (ALTER TABLE のセッションの共有ロックを待つ)
    A->>L: ヒストグラムを写し終えたら、テーブルのロックより先にカラムの統計の共有ロックを解放する
    L-->>B: カラムの統計の排他ロック
    B->>L: ヒストグラムを書き、ロックを解放する
    A->>L: テーブルのロックを排他に昇格する
```
