---
from:
  - 009_optimizer/optimizer.md#区間の木
---

```yaml
ranges:
  axis: カラムの値
  length: 12
  rows:
    - name: 条件 1 の区間
      spans:
        - { from: 2, to: 7 }
    - name: 条件 2 の区間
      spans:
        - { from: 5, to: 10 }
    - name: "条件 1 AND 条件 2: 区間の交わり"
      spans:
        - { from: 5, to: 7 }
    - name: "条件 1 OR 条件 2: 区間の和"
      spans:
        - { from: 2, to: 10 }
    - name: "`IN`: 等値の区間の列"
      apart: true
      spans:
        - { at: 3 }
        - { at: 6 }
        - { at: 9 }
```
