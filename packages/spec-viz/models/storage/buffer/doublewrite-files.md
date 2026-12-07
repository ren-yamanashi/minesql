---
from:
  - 011_storage/003_buffer/buffer_pool.md#二重書き込みバッファ
---

```yaml
band:
  unit: fraction
  rows:
    - name: "`#ib_16384_0.dblwr` (フラッシュリストからの書き出し用)"
      cells:
        - { name: 1 つ目の区画, size: 128, kind: batch }
        - { name: 2 つ目の区画, size: 128, kind: batch }
    - name: "`#ib_16384_1.dblwr` (LRU の末尾からの書き出し用)"
      cells:
        - { name: 1 つ目の区画, size: 128, kind: batch }
        - { name: 2 つ目の区画, size: 128, kind: batch }
        - { name: 単一ページ用の枠, size: 512, kind: single }
  kinds:
    batch:
      name: まとめ書きの区画
      mark: 区画
    single:
      name: 単一ページ用の枠
      mark: 枠
  above:
    - 1 インスタンスの既定では
    - 名前の数字は
    - 番号が偶数のファイルは
    - まとめ書きの区画は 4 つで
    - 区画の数は
    - 1 つの区画は innodb_doublewrite_pages
    - LRU 用のファイルは
```
