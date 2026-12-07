---
from:
  - 011_storage/002_page/tablespace_page.md#ラッチ
---

```mermaid
sequenceDiagram
    participant A as mini-transaction A
    participant L as テーブルスペースのラッチ
    participant B as mini-transaction B
    A->>L: 空きを変える操作の入口で、排他で取る
    Note over A: FSP ヘッダー、inode ページ、記述子ページのラッチを、その下で取る
    B->>L: 同じテーブルスペースの空きを変える操作の入口で、排他で取ろうとする
    Note over B: 取れずに待つ
    A->>L: mini-transaction の終わりで解放する
    L-->>B: 排他で取れる
```
