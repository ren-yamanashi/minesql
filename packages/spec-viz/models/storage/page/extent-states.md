---
from:
  - 011_storage/002_page/tablespace_page.md#extent と空きの管理
at: 状態の遷移は次のとおり
---

```mermaid
flowchart TD
    U(["未初期化 (0)"])
    F(["FREE (1)<br/>テーブルスペースの<br/>FREE リスト"])
    FF(["FREE_FRAG (2)<br/>テーブルスペースの<br/>FREE_FRAG リスト"])
    FU(["FULL_FRAG (3)<br/>テーブルスペースの<br/>FULL_FRAG リスト"])
    S(["segment が<br/>専有 (4)<br/>segment のリスト"])
    L(["segment に<br/>貸し出し (5)<br/>segment のリスト"])
    U -- "fill で extent 記述子を初期化する" --> F
    U -- "fill で初期化する (記述子ページを含む extent)" --> FF
    F -- "frag ページを払い出すために FREE リストから取る" --> FF
    FF -- "全ページが使用中になる" --> FU
    FU -- "解放で空きが生まれる" --> FF
    FF -- "全ページが空きに戻る" --> F
    F -- "segment が専有する" --> S
    S -- "segment が返却する" --> F
    FF -- "記述子ページを含む extent を segment に貸す" --> L
    L -- "貸し出しの返却" --> FF
```
