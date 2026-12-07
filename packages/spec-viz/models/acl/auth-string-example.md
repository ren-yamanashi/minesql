---
from:
  - 007_acl/acl.md#認証文字列
---

```yaml
band:
  unit: byte
  perRow: 16
  rows:
    - table: 007_acl/acl.md#1
  above:
    - 仮定
    - パスワードは
    - salt は 16 進数で
    - 反復回数は 5000 回
  examples:
    - values:
        - cells: [プラグインの印, 区切り]
          item: 認証文字列は
        - cells: [salt]
          item: salt は 16 進数で
          split: " "
        - cells: [ダイジェスト]
          item: ダイジェストは
```
