---
from:
  - 010_executor/executor.md#構成要素
---

```yaml
band:
  unit: item
  rows:
    - name: INT のカラムの値
      cells:
        - name: 値 (4 バイト)
    - name: VARCHAR のカラムの値
      cells:
        - name: 長さ (1〜2 バイト)
        - name: 値
```
