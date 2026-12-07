---
from:
  - 011_storage/003_buffer/buffer_pool.md#構成要素
  - 011_storage/003_buffer/buffer_pool.md#ブロック
  - 011_storage/003_buffer/buffer_pool.md#フリーリストと LRU リスト
  - 011_storage/003_buffer/buffer_pool.md#ページテーブル
  - 011_storage/003_buffer/buffer_pool.md#ページクリーナー
states:
  free: 空
  ready: 使う準備ができた
  page: ページが入っている
---

```mermaid
stateDiagram-v2
    [*] --> free: 起動時に確保し、フリーリストに並べる
    free --> ready: フリーリストから取り出す
    ready --> page: ページを読み込むか作り、LRU リストに入れる
    page --> free: 追い出すか、ページクリーナーがクリーンなブロックを戻す (ページテーブルから削除し、フリーリストへ戻す)
```
