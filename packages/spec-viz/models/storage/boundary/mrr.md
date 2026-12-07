---
from:
  - 011_storage/001_boundary/storage_boundary.md#開いたテーブルへの操作
at: MRR は、サーバーが
---

```mermaid
flowchart LR
    A["セカンダリインデックスで行の位置を集める (行の位置を取る)"] --> B["位置の順に並べ替える"]
    B --> C["位置で読み直す"]
```
