---
from:
  - 007_acl/acl.md#認証文字列
---

```yaml
band:
  unit: item
  perRow: 9
  rows:
    - name: 組 (b2, b1, b0) の順
      cells:
        - { name: "C[0]", kind: b2 }
        - { name: "C[10]", kind: b1 }
        - { name: "C[20]", kind: b0 }
        - { name: "C[21]", kind: b2 }
        - { name: "C[1]", kind: b1 }
        - { name: "C[11]", kind: b0 }
        - { name: "C[12]", kind: b2 }
        - { name: "C[22]", kind: b1 }
        - { name: "C[2]", kind: b0 }
        - { name: "C[3]", kind: b2 }
        - { name: "C[13]", kind: b1 }
        - { name: "C[23]", kind: b0 }
        - { name: "C[24]", kind: b2 }
        - { name: "C[4]", kind: b1 }
        - { name: "C[14]", kind: b0 }
        - { name: "C[15]", kind: b2 }
        - { name: "C[25]", kind: b1 }
        - { name: "C[5]", kind: b0 }
        - { name: "C[6]", kind: b2 }
        - { name: "C[16]", kind: b1 }
        - { name: "C[26]", kind: b0 }
        - { name: "C[27]", kind: b2 }
        - { name: "C[7]", kind: b1 }
        - { name: "C[17]", kind: b0 }
        - { name: "C[18]", kind: b2 }
        - { name: "C[28]", kind: b1 }
        - { name: "C[8]", kind: b0 }
        - { name: "C[9]", kind: b2 }
        - { name: "C[19]", kind: b1 }
        - { name: "C[29]", kind: b0 }
        - { name: "0", kind: b2, pale: true }
        - { name: "C[31]", kind: b1 }
        - { name: "C[30]", kind: b0 }
  kinds:
    b2:
      name: b2
    b1:
      name: b1
    b0:
      name: b0
  brackets:
    - { from: "C[0]", to: "C[20]", label: 4 文字 }
    - { from: "C[21]", to: "C[11]", label: 4 文字 }
    - { from: "C[12]", to: "C[2]", label: 4 文字 }
    - { from: "C[3]", to: "C[23]", label: 4 文字 }
    - { from: "C[24]", to: "C[14]", label: 4 文字 }
    - { from: "C[15]", to: "C[5]", label: 4 文字 }
    - { from: "C[6]", to: "C[26]", label: 4 文字 }
    - { from: "C[27]", to: "C[17]", label: 4 文字 }
    - { from: "C[18]", to: "C[8]", label: 4 文字 }
    - { from: "C[9]", to: "C[29]", label: 4 文字 }
    - { from: "0", to: "C[30]", label: 3 文字 }
```
