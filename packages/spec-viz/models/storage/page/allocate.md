---
from:
  - 011_storage/002_page/tablespace_page.md#ページの割り当て
  - 011_storage/002_page/tablespace_page.md#segment
---

```mermaid
flowchart TD
    R["segment が<br/>ページを要求する<br/>(ヒント、方向)"] --> H0{"ヒントの<br/>ページの<br/>extent 記述子が<br/>あるか"}
    H0 -- "いいえ (ファイルの外かフリーリミットより先)" --> H1["ヒントを 0 に<br/>置き換える"]
    H0 -- "はい" --> C1a
    H1 --> C1a{"1. ヒントの<br/>ページは<br/>segment の<br/>専有する extent<br/>にあるか"}
    C1a -- "はい" --> C1b{"ヒントの<br/>ページは<br/>空きか"}
    C1b -- "はい" --> T1["ヒントの<br/>ページを<br/>払い出す"]
    C1a -- "いいえ" --> C2a
    C1b -- "いいえ" --> C2a{"2. ヒントの<br/>extent は<br/>FREE か"}
    C2a -- "はい" --> C2b{"予約の余裕の<br/>条件を満たすか"}
    C2b -- "はい" --> T2["その extent を<br/>専有し、ヒントの<br/>ページを払い出す<br/>(続けて大きな<br/>segment への<br/>先取りを試す)"]
    C2a -- "いいえ" --> C3a
    C2b -- "いいえ" --> C3a{"3. 方向の<br/>指定があるか"}
    C3a -- "はい" --> C3b{"予約の余裕の<br/>条件を満たすか"}
    C3b -- "はい" --> C3c{"segment に<br/>extent を<br/>足せるか"}
    C3c -- "はい" --> C3d{"方向"}
    C3d -- "下へ" --> T3d["その extent の<br/>末尾のページを<br/>払い出す"]
    C3d -- "上へ" --> T3u["その extent の<br/>先頭のページを<br/>払い出す<br/>(貸し出しの<br/>extent なら<br/>最初の空きページ)"]
    C3a -- "いいえ" --> C4a
    C3b -- "いいえ" --> C4a
    C3c -- "いいえ" --> C4a{"4. ヒントの<br/>extent を<br/>segment が<br/>専有しているか"}
    C4a -- "はい" --> C4b{"その extent は<br/>満杯か"}
    C4b -- "いいえ" --> T4["ヒントの位置<br/>以降の最初の<br/>空きページを<br/>払い出す"]
    C4a -- "いいえ" --> C5
    C4b -- "はい" --> C5{"5. 使用<br/>ページ数は<br/>予約ページ数<br/>より少ないか"}
    C5 -- "はい" --> T5["NOT_FULL<br/>リストの先頭の<br/>extent の<br/>最初の空きページを<br/>払い出す<br/>(NOT_FULL<br/>リストが空なら<br/>segment の<br/>FREE リストの<br/>先頭の extent)"]
    C5 -- "いいえ" --> C6{"6. 使用<br/>ページ数は<br/>32 未満か"}
    C6 -- "はい" --> T6["frag ページを<br/>1 つ払い出して<br/>inode の配列に<br/>書く"]
    C6 -- "いいえ" --> T7["7. segment に<br/>extent を足し、<br/>先頭のページを<br/>払い出す<br/>(貸し出しの<br/>extent なら<br/>最初の空きページ)"]
```
