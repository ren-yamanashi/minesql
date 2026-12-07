---
from:
  - 011_storage/005_redo/redo_log.md#redo ログレコード
---

```yaml
band:
  unit: byte
  rows:
    - name: 0x0〜0x7F (x に値 (7 ビット))
      result: 1 バイト
      cells:
        - { name: 0xxxxxxx, size: 1, text: 先頭のバイトの上位ビットは 0 }
    - name: 0x80〜0x3FFF (x に値 (14 ビット))
      result: 2 バイト
      cells:
        - { name: 10xxxxxx, size: 1, text: 先頭のバイトの上位ビットは 10 }
        - { name: xxxxxxxx, size: 1 }
    - name: 0x4000〜0x1FFFFF (x に値 (21 ビット))
      result: 3 バイト
      cells:
        - { name: 110xxxxx, size: 1, text: 先頭のバイトの上位ビットは 110 }
        - { name: xxxxxxxx (2 バイト), size: 2 }
    - name: 0x200000〜0xFFFFFFF (x に値 (28 ビット))
      result: 4 バイト
      cells:
        - { name: 1110xxxx, size: 1, text: 先頭のバイトの上位ビットは 1110 }
        - { name: xxxxxxxx (3 バイト), size: 3 }
    - name: 0xFFFFFC00〜0xFFFFFFFF (x に値の下位 10 ビット)
      result: 2 バイト
      cells:
        - { name: 111110xx, size: 1, text: 先頭のバイトの上位ビットは 111110 }
        - { name: xxxxxxxx, size: 1 }
    - name: 0xFFFE0000〜0xFFFFFBFF (x に値の下位 17 ビット)
      result: 3 バイト
      cells:
        - { name: 1111110x, size: 1, text: 先頭のバイトの上位ビットは 1111110 }
        - { name: xxxxxxxx (2 バイト), size: 2 }
    - name: 0xFF000000〜0xFFFDFFFF (x に値の下位 24 ビット)
      result: 4 バイト
      cells:
        - { name: "11111110", size: 1, text: 先頭のバイトの上位ビットは 11111110 }
        - { name: xxxxxxxx (3 バイト), size: 3 }
    - name: 上のどれにも当たらない値 (続く 4 バイトの x に値 (32 ビット))
      result: 5 バイト
      cells:
        - { name: "11110000", size: 1, text: 先頭のバイトの上位ビットは 11110000 }
        - { name: xxxxxxxx (4 バイト), size: 4 }
  above:
    - 可変長の整数 (32 ビット) は
  examples:
    - name: 値の範囲ごとの形
      values: []
    - name: 300 (0x12C)
      rows:
        - name: 300 (0x12C) を 2 バイトの形で書く
          result: 0x81、0x2C の順
          cells:
            - { name: "10000001", size: 1, text: 上位ビットの 10 と、値の上位 6 ビットの 000001 }
            - { name: "00101100", size: 1, text: 値の下位 8 ビット }
      values: []
      brackets:
        - { row: 300 (0x12C) を 2 バイトの形で書く, at: [0, 1], label: "0x81" }
        - { row: 300 (0x12C) を 2 バイトの形で書く, at: [1, 2], label: "0x2C" }
    - name: "0xFFFFFFF0"
      rows:
        - name: 0xFFFFFFF0 を 2 バイトの形で書く
          result: 0xFB、0xF0 の順
          cells:
            - { name: "11111011", size: 1, text: 上位ビットの 111110 と、下位 10 ビットの 0x3F0 の上位 2 ビットの 11 }
            - { name: "11110000", size: 1, text: 下位 10 ビットの 0x3F0 の下位 8 ビット }
      values: []
      brackets:
        - { row: 0xFFFFFFF0 を 2 バイトの形で書く, at: [0, 1], label: "0xFB" }
        - { row: 0xFFFFFFF0 を 2 バイトの形で書く, at: [1, 2], label: "0xF0" }
```
