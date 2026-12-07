---
from:
  - 011_storage/008_transaction/transaction.md#読み書きへの切り替えとトランザクション ID
at: 切り替えでは、ロールバックセグメントを割り当て
---

```mermaid
flowchart TD
    A["ロールバックセグメントを割り当てる"] --> B["トランザクション ID を払い出す"]
    B --> C["進行中の<br/>読み書きの<br/>トランザクションの<br/>一覧に入れる"]
    C --> D{"切り替えの前に<br/>作った<br/>Read View があるか"}
    D -- "はい" --> E["Read View の作成者の ID を、新しい ID に書き換える"]
    D -- "いいえ" --> Z["切り替えを終える"]
    E --> Z
```
