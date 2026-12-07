---
from:
  - 009_optimizer/optimizer.md#区間の木
---

```yaml
band:
  unit: item
  rows:
    - name: "`(a, b)` のインデックス"
      cells:
        - name: "`a`"
          kind: range
        - name: "`b`"
          kind: equal
          pale: true
  kinds:
    range:
      name: 範囲
    equal:
      name: 等値
  brackets:
    - from: "`a`"
      label: "区間: `a > 1`"
    - from: "`b`"
      side: below
      style: label
      label: 区間に入らない
  examples:
    - values:
        - cells: ["`a`", "`b`"]
          item: e.g. `(a, b)`
          code: 2
          split: " AND "
```
