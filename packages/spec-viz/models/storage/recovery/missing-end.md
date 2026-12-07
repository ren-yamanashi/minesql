---
from:
  - 011_storage/010_recovery/recovery.md#redo ログの適用
at: redo ログを適用し終えて
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 240}}}%%
    S["redo ログを適用し終える"] --> A{"見つからないテーブルスペースが<br/>残っているか"}
    A -- "いいえ" --> F["ダーティーページをすべて書き出す"]
    A -- "はい" --> U{"残っているのは<br/>undo テーブルスペースだけか"}
    U -- "はい" --> F
    U -- "いいえ" --> L{"リカバリを強制する段階が<br/>1 以上か"}
    L -- "はい" --> F
    L -- "いいえ" --> STOP["起動を止める"]
    F --> W["redo ログを読み終えた位置から、<br/>redo ログの書き込みを再開する"]
```
