---
from:
  - 008_prepare/prepare.md#式が自分を解決する形
at: ORDER BY の名前は
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 400}}}%%
    S["ORDER BY の項目を解決する"] --> P{"位置番号か"}
    P -- "はい" --> RP["select list のその位置の項目"]
    P -- "いいえ" --> L{"select list (別名を含む) に<br/>あるか"}
    L -- "はい" --> RL["select list のその項目"]
    L -- "いいえ" --> F{"FROM のテーブルにあるか"}
    F -- "はい" --> RF["FROM のテーブルのカラム"]
    F -- "いいえ" --> E["エラー (参照先がない)"]
```
