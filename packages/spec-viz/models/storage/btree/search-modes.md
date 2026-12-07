---
from:
  - 011_storage/004_btree/btree.md#カーソル
---

| 探すキー | G        | GE       | L       | LE      |
| -------- | -------- | -------- | ------- | ------- |
| 5        | 10       | 10       | infimum | infimum |
| 20       | 30       | 20       | 10      | 20      |
| 25       | 30       | 30       | 20      | 20      |
| 35       | supremum | supremum | 30      | 30      |
