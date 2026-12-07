---
from:
  - 009_optimizer/optimizer.md#ヒストグラム
---

```yaml
band:
  unit: byte
  rows:
    - name: a の重みのバイト列
      cells: &weights
        - { name: 3 つに共通する先頭のバイト, size: 可変, kind: common, pale: true }
        - { name: 続く 8 バイト, size: 8, kind: read }
        - { name: その後ろ, size: 可変, kind: rest, pale: true, dashed: true }
    - name: b の重みのバイト列
      cells: *weights
    - name: v の重みのバイト列
      cells: *weights
  kinds:
    common:
      name: 除く
    read:
      name: 64 ビットの符号なし整数として読む (足りなければ 0 で埋める)
    rest:
      name: 読まない
```
