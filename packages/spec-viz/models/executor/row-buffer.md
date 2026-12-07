---
from:
  - 010_executor/executor.md#構成要素
  - 010_executor/executor.md#行バッファ
---

```yaml
band:
  unit: item
  rows:
    - name: 行バッファ
      cells:
        - name: NULL ビットの領域
          pale: true
          dashed: true
        - name: 1 番目のカラムの値
        - name: 2 番目のカラムの値
  brackets:
    - from: NULL ビットの領域
      side: below
      style: label
      label: MineSQL は常に 0 バイト (MySQL は NULL を許すカラムの数で決まる)
    - from: 1 番目のカラムの値
      to: 2 番目のカラムの値
      label: カラムの値を定義の順に並べる
```
