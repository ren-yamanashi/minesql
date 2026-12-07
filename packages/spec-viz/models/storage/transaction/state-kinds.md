---
from:
  - 011_storage/008_transaction/transaction.md#トランザクションの状態
  - 011_storage/008_transaction/transaction.md#担わないこと
  - 011_storage/008_transaction/transaction.md#MineSQL の設計の要点
---

| 状態                                           | MySQL | MineSQL  |
| ---------------------------------------------- | ----- | -------- |
| 未開始                                         | 持つ  | 持つ     |
| 前回が非同期にロールバックされた印つきの未開始 | 持つ  | 持たない |
| 進行中                                         | 持つ  | 持つ     |
| 2 相コミットの準備済み                         | 持つ  | 持たない |
| コミット済み                                   | 持つ  | 持つ     |
