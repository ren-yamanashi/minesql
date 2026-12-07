---
from:
  - 007_acl/acl.md#認証文字列
---

```yaml
band:
  unit: item
  perRow: 10
  rows:
    - name: x の 1 つ目
      cells:
        - { name: "0", kind: c }
        - { name: "1", kind: pseq }
        - { name: "2", kind: c }
        - { name: "3", kind: pseq }
        - { name: "4", kind: c }
        - { name: "5", kind: pseq }
        - { name: "6", kind: c }
        - { name: "7", kind: pseq }
        - { name: "8", kind: c }
        - { name: "9", kind: pseq }
    - name: x の 2 つ目
      cells:
        - { name: "0", pale: true, dashed: true }
        - { name: "1", kind: sseq }
        - { name: "2", kind: sseq }
        - { name: "3", pale: true, dashed: true }
        - { name: "4", kind: sseq }
        - { name: "5", kind: sseq }
        - { name: "6", pale: true, dashed: true }
        - { name: "7", kind: sseq }
        - { name: "8", kind: sseq }
        - { name: "9", pale: true, dashed: true }
    - name: x の 3 つ目
      cells:
        - { name: "0", pale: true, dashed: true }
        - { name: "1", kind: pseq }
        - { name: "2", kind: pseq }
        - { name: "3", kind: pseq }
        - { name: "4", kind: pseq }
        - { name: "5", kind: pseq }
        - { name: "6", kind: pseq }
        - { name: "7", pale: true, dashed: true }
        - { name: "8", kind: pseq }
        - { name: "9", kind: pseq }
    - name: x の 4 つ目
      cells:
        - { name: "0", kind: pseq }
        - { name: "1", kind: c }
        - { name: "2", kind: pseq }
        - { name: "3", kind: c }
        - { name: "4", kind: pseq }
        - { name: "5", kind: c }
        - { name: "6", kind: pseq }
        - { name: "7", kind: c }
        - { name: "8", kind: pseq }
        - { name: "9", kind: c }
  kinds:
    c:
      name: C
    pseq:
      name: Pseq
    sseq:
      name: Sseq
  above:
    - x の 1 つ目
    - x の 2 つ目
    - x の 3 つ目
    - x の 4 つ目
```
