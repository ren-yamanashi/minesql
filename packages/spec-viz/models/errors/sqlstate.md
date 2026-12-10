---
from:
  - errors/errors.md#SQLSTATE の決まり方
  - errors/errors.md#ディスパッチャ
  - errors/errors.md#SQL ステートメントの処理
outside:
  F: dispatcher
  E: dispatcher
---

```mermaid
flowchart TD
    S["Error を作る"] --> P{"エラーを作る部品は<br/>X Plugin か"}
    P -- "はい" --> N{"番号は 1317 か"}
    N -- "はい" --> Q70["SQLSTATE に 70100 を入れる"]
    N -- "いいえ" --> QH["番号によらず SQLSTATE に HY000 を入れる"]
    Q70 --> SV["深刻度は場面ごとに決まる (表の「深刻度」の列)"]
    QH --> SV
    P -- "いいえ (内部セッション)" --> QN["番号ごとに決まった SQLSTATE を入れる"]
    QN --> K{"実行中に kill を<br/>要求されたか"}
    K -- "はい" --> F["ディスパッチャが FATAL に変えて送る"]
    K -- "いいえ" --> E["ディスパッチャが ERROR で送る"]
```
