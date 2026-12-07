---
from:
  - 009_optimizer/optimizer.md#区間の木
---

```yaml
band:
  unit: item
  rows:
    - name: 複合インデックスのキーのカラム
      cells:
        - name: 飛ばすカラムの前のカラム (0 個以上)
          kind: equal
        - name: 飛ばすカラム
          kind: none
        - name: 飛ばすカラムの後ろのカラム
          kind: range
  kinds:
    equal:
      name: 定数との等値の条件だけ
    none:
      name: 条件なし
    range:
      name: 1 つの区間になる範囲の条件
  brackets:
    - from: 飛ばすカラム
      side: below
      style: label
      label: このカラムの値ごとに範囲走査を繰り返す
```
