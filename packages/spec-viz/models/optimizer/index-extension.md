---
from:
  - 009_optimizer/optimizer.md#キーの使い方の一覧
---

```yaml
band:
  unit: item
  rows:
    - name: "インデックス `(a)` のキー"
      cells:
        - name: "`a`"
          kind: defined
        - name: "`id`"
          kind: primary
          dashed: true
  kinds:
    defined:
      name: インデックスを定義したカラム
    primary:
      name: 後ろに足した主キーのカラム
  brackets:
    - from: "`a`"
      to: "`id`"
      label: インデックスの 2 カラムの等値
  examples:
    - values:
        - cells: ["`a`", "`id`"]
          item: e.g. 主キー `id`
          code: 3
          split: " AND "
```
