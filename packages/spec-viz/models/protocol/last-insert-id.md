---
from:
  - 001_protocol/communication_flow.md#実行ステータスの Notice の値
---

```mermaid
flowchart TD
    S["ステートメント"] --> I{"INSERT か"}
    I -- "いいえ" --> Z["Last Insert ID は 0"]
    I -- "はい" --> A{"AUTO_INCREMENT のカラムがあるテーブルか"}
    A -- "いいえ" --> Z
    A -- "はい" --> R{"行を入れたか"}
    R -- "いいえ" --> Z
    R -- "はい" --> G{"ステートメントが値を採番したか"}
    G -- "はい" --> F["最初に採番した値"]
    G -- "いいえ (全ての行が値を指定した)" --> L["最後に入れた行の AUTO_INCREMENT のカラムの値"]
```
