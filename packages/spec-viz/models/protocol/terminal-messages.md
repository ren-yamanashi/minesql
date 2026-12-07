---
from:
  - 001_protocol/communication_flow.md#メッセージのやり取りの規則
at: やり取りは「シーケンス」という単位で進む
---

| リクエスト              | 一連のレスポンス                                                                 | 終端メッセージ                 |
| ----------------------- | -------------------------------------------------------------------------------- | ------------------------------ |
| `StmtExecute` (SELECT)  | `ColumnMetaData` × カラム数 → `Row` × 行数 → `FetchDone` → Notice              | `StmtExecuteOk`                |
| `CapabilitiesGet`       | なし (1 往復)                                                                    | `Capabilities`                 |
| `AuthenticateStart`     | メカニズムによって `AuthenticateContinue` の往復                                 | `AuthenticateOk`               |
| (どのリクエストも)      | 失敗したとき                                                                     | `Error`                        |
