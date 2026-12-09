---
from:
  - 004_session/internal_session.md#処理の流れ
  - 004_session/internal_session.md#担うこと
at: 暗黙のコミットを要する種別は以下
---

| 種別                          | 前でコミットする | 後でコミットする |
| ----------------------------- | ---------------- | ---------------- |
| DDL                           | する             | する             |
| アカウント管理ステートメント  | する             | する             |
| `GRANT` / `REVOKE`            | する             | する             |
| `ANALYZE TABLE`               | する             | する             |
| `BEGIN` / `START TRANSACTION` | する             | しない           |
