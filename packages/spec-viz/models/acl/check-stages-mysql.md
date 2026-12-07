---
from:
  - 007_acl/acl.md#検査の 2 段階
  - 007_acl/acl.md#権限の検査の規則
---

```mermaid
flowchart LR
    %%{init: {"flowchart": {"wrappingWidth": 260}}}%%
    A["名前解決の前の検査:<br/>種別ごとに粗く<br/>(グローバル権限 →<br/>スキーマ単位 → テーブル単位)"] --> N["名前解決"]
    N --> B["名前解決の後の検査:<br/>テーブルとカラムの単位"]
```
