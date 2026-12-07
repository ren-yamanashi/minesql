---
from:
  - 011_storage/006_undo/undo_log.md#Consistent Read
  - 011_storage/006_undo/undo_log.md#Read View
at: 挿入の undo ログレコードに達したときは
---

```mermaid
sequenceDiagram
    participant W as 書くトランザクション
    participant R1 as 行 1
    participant R2 as 行 2
    participant H as History List
    participant V as 読むトランザクション
    Note over W,V: 行 1 (値 a) は、トランザクション 99 が挿入してコミット済み。ID のカウンタの次の値は 100。読むトランザクションは読み取り専用 (ID は 0) で、REPEATABLE READ
    W->>R2: 100 が行 2 (値 x) を挿入する (進行中のまま)
    W->>R1: 101 が行 1 を b に更新する
    W->>H: 101 がコミットし、トランザクション番号 102 を取って、更新 undo ログを先頭に入れる
    W->>R1: 103 が行 1 を c に更新する (進行中のまま)
    W->>W: 104 が別の行を挿入してコミットする (更新 undo ログを持たないので、番号を取らない)
    V->>V: 最初の Consistent Read で Read View を作る
    V->>R1: 行 1 を読む。今の版の 103 は一覧にあるので見えない
    V->>R1: undo ログレコードから 1 つ前の版を作る。101 は見えるので b を返す
    V->>R2: 行 2 を読む。今の版の 100 は一覧にあるので見えない
    V->>R2: ロールバックポインタが挿入 undo ログを指すので、行 2 はなかったものとして扱う
    W->>H: 103 がコミットし、トランザクション番号 105 を取って、更新 undo ログを先頭に入れる
    V->>R1: もう一度行 1 を読む。同じ Read View の一覧に 103 があるので、b を返す
    Note over W,V: READ COMMITTED なら、次のステートメントで Read View を作り直し (見えない下限 106、必ず見える上限 100、一覧 [100])、103 が見えて c を返す
```
