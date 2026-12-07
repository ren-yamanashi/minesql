---
from:
  - 011_storage/003_buffer/buffer_pool.md#ページの要求
---

```yaml
ranges:
  axis: テーブルスペースのページ番号
  length: 12
  rows:
    - name: 先読みの単位 (64 ページ)
      spans:
        - { from: 0, to: 6, name: 64〜127 }
        - { from: 6, to: 12, name: 128〜191 }
    - name: ページ
      spans:
        - { from: 4, to: 5, name: "126" }
        - { from: 5, to: 6, name: "127" }
        - { from: 6, to: 7, name: "128" }
    - name: 線形先読みで読み込む
      spans:
        - { from: 6, to: 12, name: 読み込む単位 }
  brackets:
    - over: "127"
      label: 先読みの単位は 8192 / 32 = 256 を上限で抑えて 64 ページで、127 は単位 64〜127 の末尾
    - over: 64〜127
      label: 64〜127 の外れが 8 以下で、ページ 127 の前のページ番号が 126 だとする
    - over: 読み込む単位
      label: ページ 127 の次のページ番号が 128 なら、128〜191 を読み込む
```
