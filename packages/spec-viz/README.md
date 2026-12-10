## Overview

spec-viz is a site that shows the MineSQL specification (`docs/specification/`, based on MySQL 8.4) as diagrams.

## Philosophy

### Why this site exists

- MineSQL is an RDB built from scratch to understand what happens inside MySQL, and its specification is the groundwork for a book on building MySQL.
- The specification is written precisely enough to implement from, so it is long and detailed. A reader new to MySQL internals easily loses track of where to start and where the part they are reading sits in the whole.
- This site is the map of that specification. It lets readers go from the whole down to the details without getting lost.
- Copying the diagrams of the specification as they are does not make a map. Each page first decides what it wants the reader to understand, and the choice of diagrams and their emphasis follow from that.

### The axis: the journey of one statement

- A statement sent by a client enters through the connection handler, is parsed, checked, planned and executed, and reaches the storage engine. The result travels back the same way.
- The site follows this journey. Each module page shows one leg of it.
- Some things happen outside a statement, such as startup, establishing a connection and crash recovery. They are shown as preparing for the journey or protecting its road, with how they connect to it.

### Reading order

1. Overview: the whole journey, which modules a statement passes and in what order
2. Module: one leg, what the module takes on and what it hands to the next
3. Part: the mechanisms inside a leg (such as the parts of the storage engine)
4. Relation: what modules exchange (such as the messages of the protocol)

### What each page answers, in this order

1. What is this module for? One or two sentences at the top, enough to tell its role in the journey.
2. Where is it in the journey? What it receives from the previous module and what it hands to the next. Things that are not the subject of the page are drawn pale and small, and the further they are from the subject, the more abstract they may be.
3. What is inside? Its structure and one main flow. Flows are drawn as flowcharts or sequence diagrams and how things relate as class diagrams; a page may have both.
4. Details: the other flows, byte layouts and tables come after the main flow.

### Emphasis in diagrams

- The subject of the page is drawn in a strong color and large.
- What the subject talks to is drawn pale and small, without its insides.
- Words that name different things are told apart on the page (for example, the server on the overview and the server inside the connection handler).
- Lines are few and do not tangle. When they do, raise the level of abstraction or split the diagram.

## Notations and tools

### Where the diagrams come from

- Every diagram is read from the specification (`docs/specification/`): its module tables, mermaid diagrams and byte tables. The site does not add relations or descriptions of its own.
- The build checks the pages against the specification and fails when they disagree, for example when a title in `texts/` names a diagram the specification does not have.
- The words around the diagrams (headings, hints and diagram titles) are kept in YAML files under `texts/`, not in the components, so that the site can be translated later.
- Where a page shows a text of the specification (an item, a paragraph or a heading, in any way the page shows it, and the title of a column of a section laid side by side), the words `MySQL での仕様` and `MineSQL 特有の仕様` are shown as `MySQL の仕様` and `MineSQL の仕様` wherever the text has them (`MySQL での仕様 (証明書と秘密鍵)` is shown as `MySQL の仕様 (証明書と秘密鍵)`, and `決まった位置の規則 (MineSQL 特有の仕様)` as `決まった位置の規則 (MineSQL の仕様)`). The specification is not changed. The words the site writes in `texts/`, `models/` and `support/` use `MySQL の仕様` and `MineSQL の仕様` too, but the first words that name a part of the specification (in `coverage`, `notes` or a cell of `compare`) are its words.
- A flowchart of the specification is read from any `##` section of its document but 構成要素, with the ID `<document path>#<the heading right above it>`.
- `notes` in `texts/` shows below a diagram the items of the sections it is drawn from, by their first words. A nested item is shown below the nearest of the items before it in `notes` that the specification nests it in (its parent, its parent's parent and so on), and at the top when none of them is before it: a paragraph has no item nested in it, and an item of another section (one `notesFrom` names) is not one it is nested in. The items above the bands of a model (`above`) are placed in the same way. `notes` may also name a `####` heading of those sections, by its first words as an item is named: any drawing that draws notes below it draws the heading where `notes` lists it, as a small heading that is not an item, with the items listed after it below it. No item after a heading is shown below an item before it. `coverage` counts the heading as shown, as it counts the items of the notes. `notesFrom` names, for a flowchart of the specification or a drawing of `models/`, other sections (of the document it is drawn from or of another document) whose items its notes may show too:

  ```yaml
  notesFrom:
    009_optimizer/optimizer.md#SELECT の最適化:
      - 009_optimizer/optimizer.md#担わないこと
    # The main flow of the internal session notes an item of the document of the prepare
    004_session/internal_session.md#処理の流れ:
      - 008_prepare/prepare.md#処理の流れ
  ```

  `coverage` counts an item a note shows from such a section as shown, whichever page names the item's section. The build fails when a section of `notesFrom` is not one of the specification.

- A class diagram of `models/` takes `notes` as the other drawings do, keyed by its file: the items of the sections of its `from` are shown below the diagram, and `coverage` counts them as it counts those below any drawing. A cell of `compare` that holds the class diagram draws them below it too.

  ```yaml
  # texts/storage/btree.yaml: below the class diagram of the parts of the B+Tree
  notes:
    storage/btree/components.md:
      - レコードの位置を一意に決めるキーのカラム数を持つ
  ```

- A page draws notes below each drawing of its flows, of any kind (a diagram, a table or a section of the specification, a drawing of `models/`; the tables of one title of `tables` are one drawing, keyed by the id of the first), below each class diagram of `models/`, below each further diagram of the parts of a module's page (keyed by its view, such as `storage_2`, right below the diagram and before the class diagrams that follow it, with the items of the section the diagram is in: the section of the storage engine's README under the diagram's title, or the 構成要素 section of the diagram's document), and at the end of a section the parts of its relation's texts show under a heading of their own (see Pages of relations). It draws none below its first diagram of the parts, the byte layouts below its drawings, a drawing of the flows of a part of the storage engine but the main flow (the notes are in the page's own flows), a table a cell of `compare` holds, and a drawing the parts of a relation's texts draw. A cell of `compare` draws the notes below a drawing it holds right below the drawing in the cell, drawn as those below a drawing outside the cells. The kinds of drawings of the flows are named once for the build (`drawingLists` in `site/group-drawings.ts`), and the types fail until a kind of drawing the flows get is named there.
- The build fails when `notes` names a drawing the page does not draw or draws with no notes below it, and says which: `<page> notes: <id> is not drawn`, `… is drawn as a <kind> by the parts of the relation's texts, which draw no notes below a drawing`, or `… is drawn as a <kind> with no notes below it`. A key that names the page's first diagram of the parts fails with `<page> notes: <id> is drawn from no section`.

- `breaks` in `texts/` breaks the label of a box of a flowchart of the specification where its words have `\n`, keyed by the flowchart's ID and the box's ID. The words are the label of the source with `\n` added (the source's `<br/>` left out); a line wider than the box still wraps.

  ```yaml
  breaks:
    004_session/internal_session.md#処理の流れ:
      EX: "SQL コマンドを実行する \n(行と実行ステータスは途中でデリゲートへ)"
  ```

- `participants` in `texts/` draws a participant of a sequence diagram of the specification by another name, keyed by the diagram's ID and by the name the diagram shows; the participants it does not name keep the names of the diagram. Participants given one name are drawn as one participant, at the place of the first of them in the diagram: a message between them is a message from that participant to itself, and a note over any of them is over it. `badges` names a participant by the name the page draws it by.
- The build fails when `participants` names a diagram that is not a sequence diagram of the specification the page draws (a sequence diagram of `models/` names its participants itself), or a name no participant of the diagram shows, and names the diagram and the name.

  ```yaml
  # texts/storage.yaml: the list of the commit is drawn as the transaction, and the row locks as the lock
  participants:
    011_storage/008_transaction/transaction.md#コミット:
      一覧: トランザクション
      行ロック: ロック
  ```

- A `\n` in the title of an element or a frame, or in the label of a line of a view in `texts/`, breaks its line in the drawing; the text read out to screen readers reads it as one line. A line break of a paragraph of the specification (`\` at the end of a line) is a line break in notes and descriptions, and a line may break after a `_` of a name of code.

### Diagrams drawn from the text of the specification

- A section that has only text is drawn by a diagram kept in `models/<module>/<name>.md`. The page shows it under the title of that section, in the same order as the diagrams read from the specification, and does not tell the two apart.
- A model may be kept in a directory under the module's (`models/storage/buffer/<name>.md` for a part of the storage engine). It is still a model of the module, named by its path under `models/` (`storage/buffer/lru.md`) in the texts, and the page of the document of the first section of its `from` draws it.
- The file has front matter with `from`, the IDs of the sections whose text the diagram is drawn from (`<document path>#<heading>`), and exactly one code block: a mermaid block of a class diagram, a sequence diagram, a flowchart or a state diagram, a yaml block of a drawing of links, of ranges or of a timeline, or an ebnf block of grammar rules (below).

  ````md
  ---
  from:
    - 002_connection/connection_handler.md#TLS への切り替え
  ---

  ```mermaid
  sequenceDiagram
      C->>S: CapabilitiesSet (tls = true)
  ```
  ````

- `from` may also name, after its first section, a section of a document the site does not show (`unshownDocuments` in `extract/coverage-sections.ts`), as it names any other section. The diagram is not placed in such a section nor counted by `coverage` as drawn from it, and `notes` below the diagram names its parts as it names those of the other sections of `from`. The build fails when the first section of `from` is of such a document (`models/<file>: the first section of from, <id>, is of a document the site does not show`) or the document has no such section with a text of its own (`models/<file>: <id> is not a section of the specification with a text of its own`). The other keys that name such a document or its sections (`sections`, `tables`, `drawings`, `notesFrom`, `coverage`, and `document` of a child page) still fail the build.
- The front matter may also have `states`, the names of the states of a state diagram whose sections give them none, and `at`, the first words of the part of the first section the diagram is placed at (the section's heading when not given).
- The front matter of a sequence diagram may have `replaces`: the ID of a sequence diagram of the specification in a section of its `from`, which no page draws then. The texts need no title (`sequences`) nor a place in `order` for the replaced diagram, and one fails the build as one for a diagram the page does not draw. `coverage` counts the replaced diagram as shown when the section's `models` names the model, not `drawn`.
  - The build fails when the model's diagram does not have each message and note of the replaced diagram, with the same text and the same participants at its ends (by their names), in the same order (with messages of its own between them), and names the diagram and the message: `models/<file> replaces <id>: the model has no <from> -> <to>: <text>`.

  ```yaml
  # models/storage/boundary/statement.md: also how the storage engine keeps the internal form
  from:
    - 011_storage/001_boundary/storage_boundary.md#ステートメントの実行
  replaces: 011_storage/001_boundary/storage_boundary.md#ステートメントの実行
  ```

- The front matter of a flowchart (not a tree) may have `outside`: the boxes and the frames (subgraphs) the page draws faded, as a module's page draws an element outside the module, keyed by their ids, each with whose it is. A frame is drawn faded with the boxes and the frames inside it. The value is one of these:
  - the slug of another module than the page's: drawn in that module's color made pale
  - `external`, for one of no module (a client, the server): drawn in the neutral color made pale, as the diagrams of the parts draw an external element
  - on the page of a part of the storage engine (or a page below it), another part, named as `<module>/<part>` by its directory without its number (`storage/btree`): drawn in the storage engine's color made pale, as the diagram of the part's inside draws another part
- The build fails when `outside` is not of such a flowchart, an id is no box or frame of the flowchart or is inside a frame `outside` names, or a value is none of these: the slug of the page's module, the page's part, and a part on a page of no part (the storage engine's page, whose parts are its own) are not.

  ```yaml
  # models/parser/command-kinds.md: the frame of the internal session, with its boxes プリペアする and 実行する
  outside:
    session: session
  # models/storage/boundary/statistics.md: the trigger of the statistics, the B+Tree, and the optimizer
  outside:
    AN: external
    IX: storage/btree
    O: optimizer
  ```

- In place of the mermaid block, the file may have one table: a byte table (`欄`, `大きさ`, `意味`) is drawn as a band titled by `bands` in `texts/`, and any other table as a matrix as `matrices` in `texts/` says.
- The build fails when a section in `from` is not in the specification.
- A mermaid diagram other than a class diagram may have `at` in its front matter: the first words of an item or a paragraph of the first section of `from`, where the page places it in place of the section's heading. The build fails when the words start no one item or paragraph.
- `order` in a page's texts draws drawings of the page in a section in the order it lists them, one after another where the page would draw the first of those placed in the section, keyed by the section's id. It lists every drawing the page places in the section or in a section under it: the diagrams and the tables of the specification, the byte tables drawn as bands, the models of `models/` whose first section of `from` it is, and the drawings `texts/` keys by it. It names them as `drawings` does (below): a model by its file, any other drawing by the id `texts/` keys it by, with the key after it when the id keys more than one drawing of the page (`<section id> compare`, `<section id> choices`). The drawings of a section the texts do not list stay in the order the documents write them.

  ```yaml
  # texts/storage/lock.yaml: the flowchart of the section first, then the matrices of models/
  order:
    011_storage/007_lock/lock.md#挿入:
      - 011_storage/007_lock/lock.md#挿入
      - storage/lock/duplicate-checks.md
      - storage/lock/foreign-key-checks.md
      - storage/lock/range-insert.md
  ```

- A list may also name any other drawing the page draws: one placed in another section, of the page's document or of another document, one the page takes from another page (`drawings`), a class diagram of `models/` the page would draw above its other drawings, and a classDiagram of the specification the page would draw under the heading of the classes of its relation's texts (`details.classes`), by its id (`<document path>#<heading>`) and with the title those texts give it. The list draws it in its section, and the page does not draw it where it would be: the page draws the heading of the classes only while a diagram is left under it, and the details only while something is left in them. It keeps the notes below it and the link to a child page after it (`after`), and `coverage` counts it as before.

  ```yaml
  # texts/storage/buffer.yaml: the flowchart of a round of 処理の流れ and the sequence diagram of a page written, whose
  # first section of `from` is that round, come first in the section of the page cleaner
  order:
    011_storage/003_buffer/buffer_pool.md#ページクリーナー:
      - 011_storage/003_buffer/buffer_pool.md#ページクリーナーの 1 周
      - storage/buffer/page-write.md
      - storage/buffer/cleaner-pages.md
      - storage/buffer/target-pages.md
      - 011_storage/003_buffer/buffer_pool.md#ページクリーナー
  ```

- The build fails when a section of `order` is not one of the specification, is not a section of the page (one the page draws from, or one above or under such a section), or is under another section of `order` (whose list names its drawings already), a name names no drawing of the page or more than one, a drawing is named twice (by one list or by two), a list names no drawing placed in its section (where the list is drawn) or the drawings it names placed in the section are in more than one group of the page (parts of the storage engine), a drawing placed in a section of `order` is named by no list, or a list names a drawing placed elsewhere that a cell of `compare` holds or that is the page's main flow (`mainFlow`), which the list would not move.
- `additions` in a module's texts draws on the module's diagram of the parts the elements and relations the text of the specification says but the diagram of its 構成要素 section does not draw. An element is keyed by an id of its own, as a vertex of the diagram is, with `name` and `from`; a relation has `source` and `target` (the ids of boxes of the diagram or of added elements), `label` and `from`. `from` is the section that says it (`<document path>#<heading>`).
- An added element or relation is drawn as one of the diagram is, and the texts describe and title it as one of the diagram (`elements`, `relations`): an element named after a module is that module, drawn as its peer.

  ```yaml
  # texts/session.yaml: the connection handler and a relation the text says it has with the internal session (S)
  additions:
    elements:
      CH:
        name: コネクションハンドラー
        from: 002_connection/connection_handler.md#セッション (Session)
    relations:
      - source: CH
        target: S
        label: セッションのリセットを依頼する
        from: 004_session/internal_session.md#セッションのリセット
  ```

- The build fails when `additions` is in the texts of a page that is not a module's with a diagram of the parts, a section of `from` is not in the specification, an added element has the id of a box of the diagram, or an end of a relation is neither a box of the diagram nor an added element.
- A module's page draws faded, in its own color made pale and with a smaller title, each element of its diagrams outside the module: what the module exchanges with. An element is outside the module unless the element of the module it is in is the page's module, so that the element of another module the module holds (the SQL parser, which the overview puts in the internal session) is outside it, as an element the module does not hold is. `outside` in the module's texts names, by their fqns, the elements and the frames its diagrams draw faded too, though the model puts them in the module: a part the 構成要素 section says is another module's in words the model does not read, or the frame of a part another module lists. A faded box opens what it opens when it is not faded.
- `flowOutside` in a page's texts names the boxes and the frames a flowchart of the specification the page draws draws faded, keyed by the flowchart's id, each by its id with the values `outside` of a flowchart of `models/` has (above). The build fails when it names a flowchart the page does not draw, or a box or a frame `outside` could not name.

  ```yaml
  # texts/session.yaml: the SQL command, which the list of 構成要素 calls the output of the SQL parser
  outside:
    - server.session.c
  # texts/dispatcher.yaml: the session around the parts, which the connection handler lists as its own part
  outside:
    - server.dispatcher.s
  # texts/parser.yaml: the modules the SQL command goes to after the parser
  flowOutside:
    005_parser/sql_parser.md#処理の流れ:
      PR: prepare
      O: optimizer
      X: executor
  ```

- The build fails when `outside` is in the texts of a page that draws no module's diagram, or names an element twice, the module's own element, an element outside the module already, or one none of the page's diagrams draws.

### Links between the items of two sides

- A drawing of links puts items on the left and on the right, and joins an item of one side to an item of the other with a line. An item no line joins is drawn pale with a dashed edge. Choosing an item highlights its lines and the items at their other ends until it is chosen again.
- It is a file of `models/<module>/` whose block is ` ```yaml ` with the one key `links` in place of the mermaid block. Its title is in `links` of `texts/<module>.yaml`, keyed by the file (`dictionary/column-types.md: カラムの型`).

  ````md
  ---
  from:
    - 006_dictionary/data_dictionary.md#minesql スキーマ
  ---

  ```yaml
  links:
    left:
      title: MySQL # optional, over the side
      items:
        - 整数のカラム # an item is its name,
        - name: column_statistics # or a box of the items inside it,
          detail: "`JSON`" # with words drawn beside its name
          items: [id]
    right:
      items: ["`INT`", id]
    lines:
      - left: 整数のカラム # the names of the items it joins
        right: "`INT`"
        label: ID の上限は # the first words of the item of the sections of `from` written on the line
      - { left: id, right: id }
  ```
  ````

- The items of each side stand in the order written. A line whose two items have no other line runs along a row, with rows of the other side left empty to keep the two items level, as long as it crosses none of the other such lines; any other line runs across rows. Put the items of both sides in the order of their lines so that the lines do not cross.
- The build fails when a name is twice on one side, a line joins a name that is no item of its side, two lines join the same items, the words of a label name no one item of the sections of `from`, or a line with a label does not run along a row.

### Ranges on a line

- A drawing of ranges puts rows of ranges and points along one line, each row under its name, so that the reader compares where they start and end (frames and packets of one stream of bytes, the ranges two conditions make and the range AND and OR make of them). The line has no scale: only the places relative to each other count.
- It is a file of `models/<module>/` whose block is ` ```yaml ` with the one key `ranges`. Its title is in `ranges` of `texts/<module>.yaml`, keyed by the file (`optimizer/conditions.md: 条件が作る区間`). A relation's page (`texts/relations/<slug>.yaml`) takes the same `ranges`, for a file of `models/<slug>/`, and draws it right after the heading of the first section of `from`, which is to be a subsection the page shows among the text of the specification.

  ````md
  ---
  from:
    - 001_protocol/x_protocol.md#補足
  ---

  ```yaml
  ranges:
    axis: 受信側に届くバイトの並び # what the line holds, written under its head
    length: 20 # the line runs from 0 to 20; every place is a whole number on it
    rows:
      - name: フレーム
        spans:
          - { from: 0, to: 8, name: フレーム 1, text: protobuf メッセージ 1 個 } # a box
          - { from: 8, to: 20 } # a bar, a range without a name or a text
      - name: "`IN`: 等値の区間の列"
        apart: true # drawn apart from the rows above it
        spans:
          - { at: 3 } # a point
    brackets:
      - over: フレーム 1 # the name of a range
        label: 1 つのフレームが複数のパケットに分かれて届く # words of an item or a paragraph of the sections of `from`
  ```
  ````

- A bracket stands above the row of its range, but below it when that row is the last of two or more. Its label runs from the bracket's start to the end of the line when the bracket's middle is in the first half of the line, and from the start of the line to the bracket's end otherwise. On a narrow screen each name stands above its row.
- The build fails when a place is not a whole number from 0 to `length`, a range does not end after it starts, two spans of a row overlap (a point inside a range, two points at one place), a row or a range is named twice, the first row is set apart, a bracket names no range, a label is not words of an item or a paragraph of the sections of `from`, a section of `from` is not one of the page's, a model has no title or a title has no model, or, on a relation's page, the page shows no heading of the first section of `from` among the text.

### Flows on one axis of time

- A timeline draws two or more flows of messages between the same participants side by side, one column for each flow under its title and the participants, on one axis of time running down, so that the reader sees which flow waits and which ends first (classic protocol and X Protocol sending the same requests). Every column puts a time at the same height.
- It is a file of `models/<module>/` whose block is ` ```yaml ` with the one key `timeline`, placed at the heading of the first section of `from`. Its title is in `timelines` of the page's texts, keyed by the file (`protocol/request.md: リクエストとレスポンスの対応付け`).

  ````md
  ---
  from:
    - 001_protocol/x_protocol.md#リクエストとレスポンスの対応付け
  ---

  ```yaml
  timeline:
    participants: [クライアント, サーバー] # the lifelines of every column, from the left
    flows:
      - title: X Protocol # over the column
        messages:
          - { from: クライアント, to: サーバー, text: 1 つ目のリクエスト, at: 0 } # sent at 0, received at 1
          - { from: クライアント, to: サーバー, text: 2 つ目のリクエスト, at: 0.5, takes: 1 } # takes: 1 when left out
        notes:
          - { at: 1.25, text: レスポンスはリクエストの順に返る } # words across the column at the time
  ```
  ````

- A time is a number from 0, in the time a message takes one way: a message is sent at `at` and received at `at` + `takes`. A message is an arrow from its sender's lifeline at the time it is sent down to its receiver's at the time it is received, with its words at the middle of the arrow; the words of a note stand at its time. A dashed line marked `End` ends each flow at the time its last message is received.
- The words of a message stay between its two lifelines, and those of a note between the first and the last, off the heads of the arrows, where that leaves them room enough; on a narrow column they take its width, and the heads and the points the arrows leave from are drawn over them.
- Play, Back and Next work as for a sequence diagram, on every column at once. Play moves a line of the current time down across every column, and a message sent grows from its sender toward its receiver as the time goes. Back and Next move one event at a time: a message sent, a message received, or a note shown. The events of all the flows go in the order of their times; at one time, those of the columns from the left, and in a column a message received first, then a note, then a message sent. Where motion is reduced, the drawing changes at each event without growing, and there is no Play. A message not sent yet is drawn faint and dashed, and the drawing marks the message or the note of the current event.
- The text read out to screen readers lists, for each flow, its messages and notes in the order of their times, with when each message is sent and received and when the flow ends.
- The build fails when the block is not of this form (a key it does not know, an empty list, a time that is not a number), there are fewer than two participants or a participant is named twice, a flow is titled twice or has no messages, a message is sent from or to no participant or to its sender, a time is before 0, a message takes no time, two of a flow's words (the middle of a message, a note, the mark of its end) stand at one time, a section of `from` is not one of the page's, or a model has no title or a title has no model.

### Trees

- A tree (the nodes of an expression, the kinds of a thing) is a model with `drawing: tree` in its front matter, written as a mermaid flowchart from the top down. Each line goes from a parent to a child, and the children are drawn left to right in the order of their lines.
  - `-->` or `---` is a line, `-- "label" -->` a line with a label, and `-.->` or `-.-` a line to a node drawn pale with every node below it.
  - A node without a parent is a root of its own, so that one file may draw several trees side by side.
  - `tags` gives the tags on a node, keyed by its id. A label or a tag may have code spans, and a label may break its lines with `<br/>`.

  ````md
  ---
  from:
    - 008_prepare/prepare.md#カラム参照と式
  drawing: tree
  tags:
    a:
      - 解決済み
  ---

  ```mermaid
  flowchart TD
      plus["演算子: `+`"] --> a["カラム参照: `a`"]
      plus --> one["リテラル: `1`"]
  ```
  ````

- `trees` in `texts/<module>.yaml` gives the tree its title, and may name the items of its sections that describe a node (`described`, by their first words, keyed by the node's id), shown on hover and focus.
- The page spreads the children of a node side by side under it when the tree fits the width, and else indents them below it.
- The build fails when the flowchart is not such a tree (not from the top down, a subgraph, a node other than a box or styled, a thick line, a node with two parents or in a cycle), when `tags` or `described` names no node, and when `described` names no one item.

### Syntax diagrams

- The grammar rules of a section are drawn as syntax diagrams (railroad diagrams), one for each rule under its name. The line runs from the mark on the left to the mark on the right: alternatives branch from it, a line over a part goes around a part that may be left out, and a line under a part, with an arrow pointing back, repeats it. A word or a symbol has round ends, a kind of token round ends and a dashed edge, and a rule square corners. A box of a rule drawn on the same page (but the rule's own) is a button that moves the focus and the view to that rule's diagram, which then shows a button that goes back.
- It is a file of `models/<module>/` whose one code block is ` ```ebnf `, placed at the heading of the first section of `from`. Its title is in `syntax` of the page's texts, keyed by the file (`parser/statement-entry.md: ステートメントの入口`).

  ````md
  ---
  from:
    - 005_parser/reference/sql_parser_spec.md#ステートメントの入口
    - 005_parser/reference/sql_parser_spec.md#構文の範囲
  ---

  ```ebnf
  sql_statement ::= END_OF_INPUT
                  | simple_statement ';' END_OF_INPUT?
  table_wild ::= ident "テーブル名" '.' ( ident '.' )? '*'
  ```
  ````

- `rule ::= …` starts a rule; `|` is between alternatives, `( … )` groups parts, and `?`, `*` and `+` after a part make it one that may be left out, repeated zero or more times, or repeated one or more times. `'…'` is a word or a symbol written as it is, a name without a small letter a kind of token (`END_OF_INPUT`), and any other name a rule. `"…"` right after a name is a caption drawn above its box. `x (y x)*` is drawn as `x` repeated with `y` on the line back.
- A row of parts wider than the drawing goes on in rows below one another, the line running back under a row to the start of the next.
- The build fails when the block cannot be read, a model has no title or a title has no model, a section of `from` is not one of the page's, the page draws a rule twice, or a name, a word (each part of it between spaces) or a caption is not in the text of the sections of `from` (a name or a word of letters and digits as a whole word).

### Joins between drawings

- A join makes the items of one drawing of the page light items of another: choosing a row of a table the reader picks a row of, or pointing at a node of a tree (hover or focus), marks the boxes of a flowchart, the rows of such a table, the nodes of a tree, or the boxes of the overview. The overview is drawn small beside the table whose rows light it.
- It is a file of `models/<module>/` whose block is ` ```yaml ` with the one key `joins`. `from` in its front matter names the sections it is drawn from, which are to be sections of the page's documents.

  ````md
  ---
  from:
    - 004_session/internal_session.md#SQL コマンドのプリペアと実行
  ---

  ```yaml
  joins:
    from: 004_session/internal_session.md#SQL コマンドのプリペアと実行 2 # the drawing chosen in: a table's id, or a tree's model
    to: session/analyze-histogram.md # the drawing lit: a flowchart's id or model, a table's id, a tree's model, or overview
    items: # each item of from, with the items of to it lights
      ヒストグラムを作った: [CR] # a row by the first words of its first cell, a node or a box by its id
  ```
  ````

- In place of `items`, a table may name the items it lights with one of its columns: `by: 関わるモジュール` lights, for each row, the items its cell names, separated by `、`. An element of the overview is named by its title there.
- When a row is chosen, the table says under its result which items it lights in each drawing, each with a button that brings the item into view.
- The build fails when `from` is not a table or a tree the page draws, `to` is not a drawing the page draws, the overview is lit by a tree, a name names no one item, the column of `by` is not the table's, and a section of `from` in the front matter is not the page's.

### Scenarios played step by step

- A rule that changes a state (a stack, a list, a tree) is shown by fixed scenarios the reader plays step by step, not by a simulator. The states of each step are written by hand from the specification, in a form a test of the implementation can compare its own states with.
- The file is a model (`models/<module>/<name>.md`) whose one code block is `json` instead of mermaid. It is placed at the heading of the first section of `from`, which is to be a section of the page's documents; the other sections may be of any document of the specification (a `reference/` one too). Its title is in `scenarios` of the texts of the page that draws it, keyed by the file: `texts/<module>.yaml` for a module's page (`dispatcher/expect-stack.md`), and the texts of a child page for a child page, which draws the models of its module placed in the sections it shows (`storage/ddl/log-replay.md` in `texts/storage/ddl.yaml`).
- The JSON has `draw`, the way the states are drawn, the words of that way under its name, and `scenarios`. A scenario has `name`, `point` (what it shows, optional), `start` (the state before the first step) and `steps`; a step has `action` (what happens), `result` (what comes back, optional) and `state` (the state after it). The texts are Markdown (code spans).

  ```json
  {
    "draw": "stack",
    "stack": {
      "top": "一番内側 (スタックの先頭)",
      "bottom": "外側",
      "empty": "開いている Expect ブロックはない",
      "pushed": "積んだ",
      "popped": "取り出した",
      "marked": "失敗状態"
    },
    "scenarios": [
      {
        "name": "`no_error` の中の `no_error`",
        "point": "内側の失敗は外側にも伝わる",
        "start": [],
        "steps": [
          {
            "action": "`Expect.Open` (`no_error`)",
            "result": "`Ok`",
            "state": [{ "label": "`no_error`", "status": "失敗状態でない" }]
          }
        ]
      }
    ]
  }
  ```

- The ways to draw a state:
  - `stack`: a list of blocks from the bottom, each with `status` and `label` (left out where the specification does not say it). The words name the top and the bottom, what an empty stack says, the mark of a block pushed and of one popped at a step, and the status drawn in the module's color with a mark.
  - `boxes`: `rows` of boxes side by side, each row with its `boxes` and a `name` (needed when there is more than one row), and `values` (optional): a mapping of names to texts shown above the rows (the tags of a record, a number the step keeps). Rows of boxes and a list are drawn above all the steps, where a stack is drawn above the current one.
  - `list`: `items` from the head to the tail, `divider` (optional), the place of the one divider (the index of the first item after it), and `values` as for `boxes`. An item is a box, or `{ "count": n }`, n items counted and not named, which take room by their count.
  - A box has `name`, `tags` (optional), the texts on it, and `id` (optional), what the box is across the steps when its name changes (its name when left out). A step marks the boxes it added, moved (taken out of their order, or across the divider), renamed or gave a new tag, and draws the boxes it removed dashed beyond the end they were nearer to. The values a step changed are marked too.
  - The words of `boxes` are `empty` (what an empty row says), and `added`, `removed` and `moved` (the marks of a box); those of `list` are `head` and `tail`, the same four, `unit` (what counted items are), `divider` and `parts` (the names of the parts before and after the divider). Each word but `head` and `tail` is needed only where a step draws it.
  - Every state of a scenario names the same rows and the same values, in the same order, so that the drawing does not move.

  ```json
  {
    "draw": "boxes",
    "boxes": {},
    "scenarios": [
      {
        "name": "`RENAME TABLE a TO tmp, b TO a, tmp TO b`",
        "start": {
          "rows": [{ "name": "テーブル", "boxes": [{ "name": "`a`", "id": "a", "tags": ["元の名前 `a`"] }] }]
        },
        "steps": [
          {
            "action": "`a TO tmp`",
            "state": {
              "rows": [{ "name": "テーブル", "boxes": [{ "name": "`tmp`", "id": "a", "tags": ["元の名前 `a`"] }] }]
            }
          }
        ]
      }
    ]
  }
  ```

- The build fails when the JSON is not of this form, names a way the site does not draw, has no scenario, a scenario without steps or two scenarios of one name, and when a model has no title or a title has no model. For `boxes` and `list`, it also fails when two boxes of a row or a list are one (by `id`), a divider is out of the list, a count is not a whole number above 0, the states of a scenario name other rows or values, or a step draws what the words do not name (an empty row or list, counted items, a divider, or a box added, removed or moved).

### Pages of documents and sections side by side

- A module's page shows its first document. `children` in a page's texts makes a page of its own under that page of another document of the module (`document`), of sections of the specification's documents (`sections`, below), or of the byte tables of sections the page above shows (`tables`, below), and a child page may have children of its own. `document` is relative to the directory of the document of the page above (the module's directory for a module's page), so that it may name a document of `reference/` or of a part of the storage engine.

  ```yaml
  # texts/connection.yaml: the page /connection/x-plugin, with its texts in texts/connection/x-plugin.yaml
  children:
    x-plugin:
      document: x_plugin.md
      title: X Plugin
      after: 002_connection/connection_handler.md#処理の流れ
  # texts/storage.yaml: the page /storage/page, with its texts in texts/storage/page.yaml
  children:
    page:
      document: 002_page/tablespace_page.md
      title: テーブルスペースとページ
  ```

- The page above links to a child page after the drawing `after` names, a drawing of its flows or a class diagram of `models/` it draws (right below the class diagram and the notes below it), and to a child page of a document of `reference/` (which has no `after`) at its end, before its table of support when it has one. A child page draws the diagram of its document's parts at its top, and none when the document has none. `models/` and `coverage` work on a child page as on a module's page.
- `leadsTo` in a page's texts links, after a drawing of the page, to any other page and to the drawings and the byte tables of other pages, keyed by the drawing as `after` names it. A destination is a page's path (`/connection/auth-handler`), or the id of a drawing or a byte table a page draws, named as `drawings` names a drawing (a model of `models/` by its file, any other drawing by the id `texts/` keys it by, with that key after it to name one of the drawings of the id): a drawing of a page's flows (one `order` may name), a class diagram of `models/` a page draws above its drawings, a classDiagram of the specification the parts of a relation's texts draw, or a byte table. The build finds the page: the page a field's `opens` opens a byte table on, and for any other drawing the page that draws it, where the link leads to the first of the page's drawings the id names.
- The links stand after the links to child pages, in the order of the list, and look as they do: `Open the page of <title> ▸` for a page, and `Open <title of the drawing> on the page of <title> ▸` for a drawing or a byte table, with the titles the page gives them. A link moves to the page; to a byte table, it opens the table there as `opens` does; to a drawing, it brings the drawing into view and moves the focus to it as a jump inside a page does, and keeps it in view while the drawings above it are drawn, until the reader scrolls or moves the focus. The URL is the page's path. `coverage` does not count the links.

  ```yaml
  # texts/protocol/authentication.yaml: after the sequence diagram, links to the class diagram of the messages of
  # authentication on /protocol/messages and to the page of the authentication handler
  leadsTo:
    protocol/reference/authentication.md:
      - 001_protocol/reference/message_spec.md#認証 (セッション確立)
      - /connection/auth-handler
  ```

- The breadcrumbs lead from the overview down to the page, and the sidebar lists the child pages of the page shown and of the pages above it. The child pages of a page are in the order `children` of its texts names them, in the sidebar and in the links to them.
- The build fails when a document of `children` is not under the module's directory or is shown by another page, when two pages take the same path, when a reference document has `after` or `stage` (below) or another document has neither (but the page of a part, below), when `after` names neither a drawing of the page's flows nor a class diagram of `models/` the page draws, or names one a cell of `compare` holds (the cell draws it without the link after it), when texts that name `children` are of no page, and when a file under `texts/<module>/` is the texts of no child page. It fails when a key of `leadsTo` is not a drawing `after` may name, a destination is the path of no page, names a drawing or a byte table no page draws, names a drawing (not a byte table) more than one page draws or one without a title, or is the page itself or a drawing or a byte table of it, and when two links after one drawing lead to one place (a link to a child page and a link of `leadsTo`, or two links of `leadsTo`).
- `compare` in `texts/` lays a section out in two columns, under its items that start with the titles of the columns as the page writes them (`MySQL の仕様` and `MineSQL の仕様`, which take the items `MySQL での仕様` and `MineSQL 特有の仕様`, unless `columns` says), or as `rows` says. A cell of `rows` names an item (`item`), a table of the section (`table`), or a drawing of the page (`drawing`; a byte table of the page drawn as a band is one, named by the id `order` names it by), and the page draws the drawing in that cell only. When the cell of a table follows the cell of an item that the specification writes the table in, the item's cell shows the items nested in it that are written before the table, and those written after it are shown right below the table, indented as they are below the item. It leaves out the parts `coverage` reads as shown by the drawings and the items shown below a drawing: one of the page, or one drawn from the section that another page takes (`drawings`) or that a page of byte tables writes notes below (a table of `models/`). With `element`, the section is shown below the page's diagram when the reader chooses that element.

### Pages of the parts of a module and of byte layouts

- A page of sections shows one part of a module (level 3): what it holds, how its state changes, its rules and its steps, which the specification may write in several sections of the module's documents. `sections` names them (`<document>#<heading>`, as `coverage` names sections), a heading of any depth (`##`, `###`, `####` …), each with the sections under it but those another page names: a page that names a `####` section takes it, with the sections under it, from the page that names the section it is under. A diagram of the specification is in the section of the heading right above it, but a drawing `texts/` keys by a section and a model of `models/` are in the `##` or `###` section they name, so that a page of a `####` section draws neither. A section may be of any document of the specification: one of another module's document (`004_session/internal_session.md#SQL コマンドのプリペアと実行` on a page of the SQL parser) leaves the pages of that module, and the page draws the models of `models/` of any module placed in it. `element` names the element of the first diagram of the page above that is the part (its fqn): the element's box opens the page, so that the page has no `after`.

  ```yaml
  # texts/connection.yaml: the page /connection/client, with its texts in texts/connection/client.yaml
  children:
    client:
      sections:
        - 002_connection/connection_handler.md#接続 (Client)
        - 002_connection/connection_handler.md#接続とセッションの状態遷移
        - 002_connection/connection_handler.md#TLS への切り替え
      element: server.conn.s.c
      title: 接続
  ```

- The page draws at its top the first diagram of the page above scoped to the element: the element in its color, no smaller than a box of the size `small`, and, faded, the elements it goes with in that diagram (those its relations there join it to, of its module or of another, the element it is inside and those inside it), with its relations to them as that diagram labels them. The card around the diagram is no taller than the diagram. Below, it draws what is in its sections as a module's page draws its own: the diagrams and the byte tables of the specification, the models of `models/` whose first section of `from` is one of them, and the drawings `texts/` keys by one of them. The page above draws none of these, and shows the sections no page of sections shows.
- A page of sections without `element` is linked to after `after`, as the page of a document is. When its sections hold the 構成要素 section of a document, it draws the diagram of that document's parts at its top.
- A stage of a flow the page above plays may open a page of a document, of sections, of byte tables or of drawings alone in place of `after`, when the stage is not an element of a diagram: `stage` names the sequence diagram or the flowchart (`drawing`, its id), and the note of the sequence diagram that begins the stage (`note`, the words its text starts with) or the box of the flowchart (`box`, its id). The diagrams the page above plays are its flows, its main flow and the main flow of its relation.

  ```yaml
  # For example, in texts/protocol.yaml: the note of 3. 認証 (セッション確立) on the main flow opens the page
  # /protocol/authentication
  children:
    authentication:
      sections:
        - 001_protocol/communication_flow.md#3. 認証 (セッション確立)
        - 001_protocol/reference/message_spec.md#認証 (セッション確立)
      stage:
        drawing: 001_protocol/communication_flow.md#全体像
        note: 3. 認証
      title: 認証
  # On a flowchart, box names the box in place of note: here the box W3 (コマンド処理) of the flowchart of 処理の流れ
  children:
    <page>:
      stage:
        drawing: 002_connection/connection_handler.md#処理の流れ
        box: W3
  ```

- The note is framed in the module's color, with the link to the page in it, and the main flow of a relation shows the link under the step the note begins too. The note fades as the other notes do before and after its step, but the link in it does not: it is as strong whether the step is still to come, the current one or played. The box is edged in that color with ▸ at its top right corner, shows the page's title on hover, and opens the page when clicked or with Enter when it has the focus; a line under the flowchart says so.
- The build fails when a page has `stage` with `after` or `element`, `drawing` is not a sequence diagram or a flowchart the page above plays, the words of `note` start no note or more than one note of the diagram, `box` is not a box of the flowchart, `note` is given for a flowchart or `box` for a sequence diagram, or two pages name one stage.
- A box of a diagram of another page that opens no other page by itself may open the page: `openedBy` in the page's own texts names it, the element (its fqn) keyed by the diagram (the view's id), or several boxes of one diagram as a list of elements. The page may be any page that draws a diagram at its top, which the box opens, such as a module's page (`/session`, from the box of the internal session on the diagram of the boundary of the storage engine) or a page below a module (the example below).

  ```yaml
  # For example, in texts/parser/sql-command.yaml: the box of SQL コマンド on the diagrams of the internal session and
  # of the prepare, and the boxes of the SQL commands of DDL and of ANALYZE TABLE on the diagram of the boundary of the
  # storage engine open the page /parser/sql-command
  openedBy:
    session: server.session.c
    prepare: ext_p2
    storage_3: [ext_d, ext_a2]
  ```

- The build fails when a diagram of `openedBy` is not a diagram of the site, the element is not in it, the page draws no diagram at its top, the box opens another page by itself (the page whose diagram at its top is scoped to the box's element, as a module's page, the page whose `element` it is and the page of a part of the storage engine are, which the box opens on any diagram that draws the element), a list is empty or names one element twice, or two pages name one box of a diagram.
- The diagram of the parts of another document of the module whose 構成要素 section no child page shows is drawn into the module's first diagram, with its relations, instead of below it.
- A page of byte tables shows the byte layouts of sections the page above shows (level 4), under the heading Byte layouts: the byte tables of the specification in the sections of `tables`, the byte tables of `models/` placed in them, and the bands made of those tables. It draws no diagram at its top. The page above keeps the other parts of those sections (the rules) and links to the page after the drawing `after` names. A part the page writes in the notes below a byte table of `models/` counts as shown in the coverage of its section, as a part below a drawing the page takes does (`drawings`, below).
- The page draws the bands of the byte tables of the specification among its other drawings under the one heading, each at the place of its table in the section, so that `order` (above) may set it beside the drawings of its section. A field of a band drawn among a page's drawings opens another band drawn among them, as a field of the byte layouts below a page's drawings opens another of those.

  ```yaml
  # texts/connection/account-verification.yaml: the page /connection/account-verification/credentials, with its texts
  # in texts/connection/account-verification/credentials.yaml
  children:
    credentials:
      tables:
        - 002_connection/authentication.md#アカウント照合ハンドラ (Account_verification_handler)
      title: 資格情報
      after: 007_acl/acl.md#1
  ```

- `drawings` takes drawings another page draws of its own (a model of `models/` it draws, or a drawing of a section it shows) to the page, which draws them in its place. That page may be any page of any module: the page above, a page two levels up, a sibling, or a page of another module. A child page names them with `document`, `sections` or `tables`, or alone (below); a page no `children` make (a module's page) names them in its own texts. A page of byte tables takes the drawings of the fields of its byte tables and of how values are written into bytes (bands, trees, class diagrams, drawings of ranges). It names a model of `models/` by its file, and any other drawing by the id `texts/` keys it by: a section (a drawing of its items, such as `intervals`, `formulas` and `compare`), a table or a diagram of the specification (`<section id>`, `<section id> 2`, `<section id> table`), or a byte table of another page `bands` places in a section. Such an id names every drawing it keys; with the key of `texts/` after it (`<section id> formulas`, `<section id> compare`, `<section id> choices`), it names the drawing of that key only, and the other drawings of the id stay on the page that draws them. The texts of a drawing taken (its title, the notes below it) are the page's, keyed as on the page it is taken from, and the coverage of its section stays with the page that names the section, where a part the page that takes the drawing writes in the notes below it counts as shown (as a part that page writes, which `trim` and `reword` of the section change), and the other parts count as they do without the drawing taken.

  ```yaml
  # texts/prepare.yaml: /prepare draws the model of the optimizer that reads a histogram when the prepare opens a
  # table, in place of the optimizer's page
  drawings:
    - optimizer/histogram-read.md
  ```

- A page without a diagram of the parts (a page of byte tables or of drawings alone, a relation's page) draws the class diagrams of `models/` it takes before its other drawings, each class in the page's color. `elements` of their `classes` names elements of the model, which the page need not draw.
- A page of drawings alone (`drawings` without `document`, `sections` or `tables`) shows no section and draws only the drawings it takes, under the heading Byte layouts, as a page of byte tables does: the byte layouts the specification writes without a byte table (level 4). It is linked to after `after`, or opened by `stage`, as a page of byte tables is.

  ```yaml
  # texts/executor.yaml: the page /executor/sort-key draws the band of the sort key in place of /executor
  children:
    sort-key:
      drawings:
        - executor/sort-key.md
      title: ソートキーの並び
      after: 010_executor/executor.md#ORDER BY と LIMIT
  ```

  ```yaml
  # For example, in texts/acl.yaml: a page of the byte table of the authentication string that also draws how the
  # digest is written into characters and the table the reader picks a row of
  children:
    authentication-string:
      tables:
        - 007_acl/acl.md#認証文字列
      drawings:
        - acl/digest-table.md
        - acl/digest-text.md
        - 007_acl/acl.md#認証文字列
      title: 認証文字列の形式
      after: acl/initial-password.md
  ```

- A message of a sequence diagram opens a table of any page as `opens` says, keyed by the diagram's id and by the message's text (matched as the text of an envelope is matched with the title of a table). A field of a byte table, drawn as a table or as a band, opens a table of another page as it opens one of its own page. Opening a table of another page moves to that page and brings the table into view.

  ```yaml
  # texts/connection.yaml: the message opens the band of the credentials on /connection/account-verification/credentials
  opens:
    002_connection/authentication.md#処理の流れ:
      AuthenticateContinue (デフォルトスキーマ \0 ユーザー名 \0 計算値): connection/credentials.md
  ```

- `coverage` works on these pages as on a module's page, and on every page:
  - `sections` names only the sections the page shows: a page of sections those of `sections`, a page of byte tables or of drawings alone none, and any other page those no page of sections names.
  - `drawn` and `models` may name a drawing of any page.
  - A document `finished` names on one page is finished on every page that names sections of it.
- The build fails when a section of `sections` or `tables` is no section of the specification, two pages of any modules name one section (or one page names a section of a document another page shows), `tables` names a section the page above does not show or one in which, with the sections under it, neither the specification nor `models/` has a byte table, a drawing of `drawings` is neither a model of `models/` nor a drawing of the specification (a byte table of the specification moves with `tables`), is not one any page draws of its own, is one the page itself draws, is a drawing of the specification the texts of the page do not key, is taken by two pages, is still named by the texts of the page that draws it (a diagram of a page below is drawn by the page above whose `mainFlow` names it), is drawn by a part of a relation's texts (`texts/relations/`) other than a classDiagram a page of that relation takes, or is a section as written (`prose`), which the page that shows the section would show too, the texts of a page that takes drawings name with a key other than `flows`, `sequences` and `states` a drawing in a section another page shows, from which the page draws only because a drawing it takes is drawn from it (`from`), while the page takes neither the drawing's id nor the id with that key after it (the page would draw it as the page that shows the section does), the own texts of a child page name `drawings`, a page has both `element` and `after`, a page of sections, of byte tables or of drawings alone has none of `element`, `stage` and `after`, `element` is given without `sections` or with the diagram of the parts of a document, the element is not in the first diagram of the page above, two pages under one page name one element, `opens` names a diagram that is not a sequence diagram of the page or a message its diagram does not have, no page has a table that is opened, `compare`, `formulas` or the `in` of a band names a section the page does not draw from, or `coverage` names a section the page does not show.

### Pages of the parts of the storage engine

- Each part of the storage engine (a directory of `011_storage/` its README lists) has a page under `/storage` for its document (the one outside `reference/`). The page draws the diagram of the 構成要素 section of its document at its top, as the inside of the part: the subgraph named after the part (or after the storage engine) is the part, and the vertices inside it are its parts. The elements outside the part (another part, another module, an external element) are drawn faded in their own color made pale, as the elements an element's page goes with are: the part, its parts and the storage engine around it are drawn as they are.
- The element of a part opens its page, on the diagrams of `/storage` and of the other parts, so that such a child has no `after` or `stage`. The build fails when it has one.

  ```yaml
  # texts/storage.yaml: the page /storage/buffer, with its texts in texts/storage/buffer.yaml
  children:
    buffer:
      document: 003_buffer/buffer_pool.md
      title: バッファプール
  ```

- `texts/storage/<part>.yaml` has what a module's texts have: the descriptions of the elements of its diagram and the titles of its relations (those `texts/storage.yaml` gives may be left out), the titles of the diagrams of its document (`flows`, `sequences`, `layouts` …), `coverage`, and `children` for its `reference/` documents. Its models are kept in `models/storage/<part>/`.
- `lifts` in `texts/storage.yaml` draws on the diagrams of `/storage` (`storage`, `storage_2`) the lines that elements outside the parts (the prepare, the executor) have, in the diagrams of the parts' insides, with a part or an element inside it: each is drawn as a line with the part's box. Keyed by the view's id, it lists those elements by their fqns; a mapping of an fqn to another (`server.session: ext_s2`) draws the lines of the first at the box of the second. The element is drawn faded (its own color made pale), and a part the diagram does not draw yet is drawn with its lines.
- The lines of one element and one part in one direction are one line. As for the diagram's other elements and lines, `elements` of the texts describes the element and `relations` titles the line (`<source> -> <target>`), with the labels the diagrams of the insides give the lines it stands for, one on a line.

  ```yaml
  # texts/storage.yaml: the lines of the executor with the parts, drawn to the parts' boxes on the first diagram of
  # /storage, and those of the internal session, drawn from ext_s2, the box that diagram draws for it
  elements:
    server.session.executor: ""
  lifts:
    storage:
      - server.session.executor
      - server.session: ext_s2
  relations:
    server.session.executor -> server.engine.bd: "走査・検索し、行を読み書きする\nロック読み取りで行ロックを取る"
    ext_s2 -> server.engine.tx: コミットとロールバックを指示する
  ```

- A diagram laid out by hand (`layouts/`) is laid out again in draw.io when `lifts` adds to it, as when the specification adds to it: the build fails until then.
- The build fails when a view of `lifts` is not a view of the page, an element drawn in the place of another is not an element, or a listed element has no line with a part in the diagrams of the parts' insides.
- A child page draws its drawings without the headings of the parts that `/storage` groups them under.
- `/storage` draws its main flow (`mainFlow` in `texts/storage.yaml`) though those are diagrams of the documents of parts (`006_undo/undo_log.md`, `008_transaction/transaction.md`): a page whose `mainFlow` names a diagram of the document of a page below it draws the diagram in place of that page.
- `id` of `mainFlow` names one diagram, or a list of diagrams the page draws in the order of the list under the heading of the main flow, each under its own title with its notes, as the page draws its other drawings. A model of `models/` of a page below is one the page takes with `drawings`. The build fails when a diagram of the list is named twice, or the page has none or more than one of an id.

  ```yaml
  # texts/storage.yaml: the main flow across the parts, with the titles, the badges and the notes of the diagrams of
  # undo ログと MVCC and トランザクション moved from their texts
  mainFlow:
    id:
      - 011_storage/006_undo/undo_log.md#行の変更
      - 011_storage/008_transaction/transaction.md#コミット
      - storage/transaction/commit-read-only.md
    heading: Main flow
    restHeading: Details
  drawings:
    - storage/transaction/commit-read-only.md
  ```

- What LikeC4 cannot draw of a diagram of the specification is drawn apart or left out:
  - A vertex named after an element that holds the module (`サーバー (DDL の SQL コマンド)`), or after a module that holds another module the diagram draws (`内部セッション` beside `エグゼキュータ`), is an element of its own: LikeC4 has no relation between an element and one inside it, and draws a module around the modules inside it, leaving out its own relations.
  - An arrow from an element to itself is left out, with a warning of the build.
- A field opens a table of another page only as `opens` in `layouts` says (a field named after a table opens it only on its own page). The field moves to that page and opens the table there. The build fails when no page has the table.

  ```yaml
  # texts/storage/btree/layouts.yaml: ファイルヘッダー of ページの配置 opens ヘッダー on /storage/page/layouts
  layouts:
    011_storage/004_btree/btree.md#1:
      opens:
        ファイルヘッダー: 011_storage/002_page/tablespace_page.md#6
  ```

### Pages of the documents across the specification

- The documents no module's directory holds have pages of their own, listed in the sidebar after the modules under their own heading: a directory at the root of the specification the module table names no module in (`errors/`) is the page `/<directory>`, which shows its documents (README.md aside), and a Markdown file at the root other than README.md is the page `/<file without .md>`. Each page is titled with the title of its first document and draws no diagram of the parts.
- The site does not show the documents of `unshownDocuments` (`extract/coverage-sections.ts`): `glossary.md` lists the terms the specification is written in, `ideology.md` records why the specification is what it is, and the reference documents of the modules and the parts whose pages are split into the levels (such as `002_connection/reference/`, with its README) and of the list of errors (`errors/reference/errors_spec.md`) write details of MySQL's implementation that answer no question of their pages, which a reader of MineSQL's specification does not need. They have no page and are not counted by `vp run coverage`; the build fails when a child page names one (as its `document`, or by a section of `sections` or `tables`) or a page takes a drawing of one (`drawings`), and a table of support may still name a line of one as its source.
- Such a page is written as a module's page is: its texts are `texts/<slug>.yaml`, its models are `models/<slug>/<name>.md`, and `coverage`, `children` (a directory's page only, for the documents of the directories under it) and the drawings of `texts/` and of `models/` work on it as on a module's page.
- The build fails when a directory has no document, or such a page takes the path of a module or of another page.

### Tables of support of MySQL's features

- Which features of MySQL MineSQL has is kept in `support/<directory>.md`, one file for each directory of the specification (`003_dispatcher.md`, `errors.md`), under two sections. The place of the files is one constant (`supportDir` in `plugins/spec-model.ts`).
  - `## 対応表`: a nested bullet list of three levels at most, a feature with its mark on each line. A row with rows below it is ○ when they are all ○, × when they are all ×, and 一部 otherwise.
  - `## ○/× で表せないもの` (optional): a flat bullet list of the features no mark tells. It is checked as the table is, but not shown on the site.

  ```md
  ## 対応表

  - 一部 管理コマンド: SQL を使わずにサーバーの機能を呼ぶコマンド (出どころ: docs/specification/003_dispatcher/command_dispatcher.md:154)
    - ○ `ping`: 接続の生存確認 (出どころ: docs/specification/003_dispatcher/command_dispatcher.md:154)

  ## ○/× で表せないもの

  - `list_clients` の対象: 常に同じアカウントの接続だけ (出どころ: docs/specification/003_dispatcher/command_dispatcher.md:155)
  ```

- The page `/support`, listed with the pages across the specification, shows every table under the name of its module, which links to the module's page. A module's page (`/storage` for the storage engine, not the pages of its parts) shows its own table at its end, with a link to `/support`. Each heading tells how many rows, at every level, have each mark.
- A table shows the rows of the first level, each its mark and its name. Choosing a row opens its description, its source and the rows of the level below it, which open the same way; choosing it again closes it. A mark is told by its sign (○, × or 一部) as well as by its tint.
- The build fails, listing every error, when a line is not of this form (a row without a mark, an item without a source, a row of a fourth level), a source is no file of the specification or is past the end of its file, a mark does not match the rows below it (or 一部 is on a row without them), or a file is named after a directory of no page.

### Tables and sections shown as written

- `tables` in `texts/` shows tables of the page's documents as written, each under the nearest `####` heading above it in its section (the heading of its section when none is), under one title with a box above them: the words typed in it keep the rows that hold them all (a letter of another width or case counts as the same letter). A table is named by its id (`<section id>`, `<section id> 2` for the second table of a section); the drawing is placed at its first table and takes that table's id.

  ```yaml
  tables:
    エラーの一覧の表: # the title
      - errors/errors.md#接続と capability
      - errors/errors.md#認証
  ```

- `prose` in `texts/` shows sections as the specification writes them, each under its heading, its `####` subsections included. `coverage` names such a section by its own id in `drawn`, and every part of the section counts as shown.

  ```yaml
  prose:
    - 008_prepare/reference/prepare_spec.md#エラーの番号
  coverage:
    sections:
      008_prepare/reference/prepare_spec.md#エラーの番号:
        drawn: [008_prepare/reference/prepare_spec.md#エラーの番号]
  ```

- The build fails when a title has no table, a table or a section is not of the page's documents, a table is named twice, or a section of `prose` has a mermaid diagram (drawn among the page's diagrams, not as text).

### Pages of relations

- A relation of the overview with a directory of its own in the module table (`001_protocol/`) has a page at `/<slug>`, opened by its line in the overview. `texts/relations/<slug>.yaml` gives the parts of the page that only a relation has: the purpose, why, the map of where it sits, the main flow played beside its steps, the frame, and the sections of the specification shown as they are written under `details`.
- The relation's directory is read as a module without a diagram of its parts: `texts/<slug>.yaml` takes the keys of a module's texts (`children`, `coverage`, and the titles of the models of `models/<slug>/`) but `purpose`, `elements` and `relations` (left empty), and a child page has its texts in `texts/<slug>/<name>.yaml` as a module's does. The models are drawn after the parts of the relation's texts.

  ```yaml
  # texts/protocol.yaml: the page /protocol/communication-flow, with its texts in texts/protocol/communication-flow.yaml
  elements: {}
  relations: {}
  children:
    communication-flow:
      document: communication_flow.md
      title: X Protocol の通信の流れ
      after: 001_protocol/x_protocol.md#メッセージ構造 (フレーム)
  ```

- Each part of `texts/relations/<slug>.yaml` is shown by the page that shows its section (the main flow by `inside.flow.section`, the frame by `inside.frame.section`, each of `details` by its own section, a classDiagram by the section it is in): a page of sections when its `sections` name it, else the page that shows its document. A page of the relation takes a classDiagram with `drawings` by its id, titled by `details.classes.titles`. The purpose is shown by the relation's page. The frame and its example, and the features and the comparison are on one page.
- `after` of a child page may also name a section the relation's texts show under a heading of their own (`journey.layers`, `inside.flow`, `inside.frame`, a section of `details`): the link stands at the end of that section.
- `notes` of the texts of the page that shows such a section (`texts/<slug>.yaml`, or the texts of a child page) may be keyed by the section, named as `after` names it: the items stand at the end of the section, before the links to the child pages, drawn as the notes below a diagram are. `notesFrom` names other sections for it as for a diagram of the specification, and `coverage` and `support` take the items as the notes below a diagram. A drawing the parts draw in a section (a diagram, a table, a classDiagram) draws no notes.

  ```yaml
  # texts/protocol.yaml: the default scope of Notice, which the message reference writes, at the end of the rules of
  # the exchange among the details of /protocol
  notes:
    001_protocol/communication_flow.md#メッセージのやり取りの規則:
      - "`scope` の既定は"
  notesFrom:
    001_protocol/communication_flow.md#メッセージのやり取りの規則:
      - 001_protocol/reference/message_spec.md#Notice
  ```

- For `coverage`, a section the parts show as it is written (its `####` subsections too) shows all its parts: its items and paragraphs as text, and its tables and diagrams by the ids `drawn` names them with (`<document>#<heading>`, numbered for the second of a kind under one heading; a byte table is also `<document>#<n>`). A step of the main flow shows the parts from its first table on. A drawing of ranges the relation's texts title is a model the page draws (`models`).
- A drawing of ranges titled in `ranges` of `texts/relations/<slug>.yaml` stands under the heading of its section among the relation's parts; any other model of `models/<slug>/` is titled in `texts/<slug>.yaml` and drawn as on a module's page. A class diagram of models/ is drawn after the parts of the relation's texts, as a relation's pages have no diagram of the parts.
- The build fails when a part's document is shown by no page, the parts that go together are split, a child page is linked to after neither a drawing of its page's flows, a class diagram of `models/` its page draws, nor such a section, or `texts/<slug>.yaml` gives a purpose.

### Which diagram shows each section

- `coverage` in `texts/<module>.yaml` names, for each section of the specification (`<document path>#<heading>`, for `##` and `###` headings with text), how the site shows it. `drawn` and `models` may go together; `by` stands alone:
  - `drawn`: the IDs of the views, diagrams or tables read from the section
  - `models`: the files under `models/` drawn from the section
  - `by`: the sections whose diagrams show it, for a section that sums up others
- The site does not show the sections headed 参考資料 (`unshownSectionTitles` in `extract/coverage-sections.ts`), which list the sources the specification cites and which a reader of MineSQL's specification does not need, and the section headed 仕様 of a README (`isUnshownSection`), which lists the documents of its directory and which a reader reads through the documents it links to (a section headed 仕様 of another document is a section). `coverage` cannot name them, and `vp run coverage` does not count them.
- A section is made of parts: list items (nested ones too), paragraphs, `####` headings, tables and diagrams. A table or a diagram is shown when `drawn` names it (a flowchart also when `drawn` names a view), and every part of a section shown as written (`prose`) when `drawn` names the section. Any other part is shown when the page shows its text (a note below a diagram, the line above a table, a limit of an interval diagram, a label of a line of a drawing of links, a description of a class or of a node of a tree), or when `read` names it as one the diagrams show.
- The overview's `coverage` (`texts/index.yaml`) names the sections of the specification's README.md: its diagram draws the flowchart of 全体像 (`drawn: [index]`) and the module table, whose rows are its elements (`drawn: [README.md#モジュール]`).
- A table is named `<section ID>`, `<section ID> 2` and so on in the order written; in a section with a diagram above its first `####` heading, whose ID is also `<section ID>`, the tables are `<section ID> table`, `<section ID> table 2` and so on.
- `read` and `later` name parts by their first words, which must match one part of the section. When two or more parts start with the same words, `<words> @<n>` names the n-th of them in the order written (`手順 @2`), and the words alone fail the build. `later` lists the parts that the site does not show yet, and may name a table or a diagram by its ID; `later: true`, standing alone, leaves the whole section for later, counted as a section without a way.
- `support` lists the parts that the table of support of the page's module, or that of the module that does the part's feature, tells (a comparison with MySQL, such as what MineSQL does not have), named as `later` names them, and the site shows them on no page; `support: true`, standing alone, leaves the whole section to the table of support.
  - A page draws no flowchart, sequence diagram or state diagram of the specification that `support` names or that is in a section with `support: true`, and the diagram counts as told by the table of support. A title, `flowOutside` or another text of the texts for such a diagram fails the build as one for a diagram the page does not draw.
  - The site leaves such a part out where a page takes it as text beside a drawing: the notes below a diagram (those `notesFrom` takes too), the item above a table the reader picks a row of, the items above a band, the descriptions of the nodes of a tree and of the classes of a class diagram, the item a matrix marks a row with, the label of a line of a drawing of links, and the events below a state diagram. A note, an item above a band or a mark is left out with the items nested in it, and the events with their title when no item is left or the title is such a part.
  - The build fails when a page shows such a part in a way that cannot leave one part out: a section shown as written (`prose`), a table or a diagram it draws (a table, a class diagram, a flowchart by a view `drawn` names, or a diagram the texts of a relation's page draw), a limit of an interval diagram, a formula, a section laid in two columns (`compare`), the class diagram that reads it (`read` of `classes`), or the texts of a relation's page. The failure names the way: `<page> coverage <section> support: <part> is shown by <way>`.
  - The build also fails when a part is in `support` and in `read` or `later`, and when a page whose module has no table of support (`support/<directory>.md`, the overview's page among them) uses `support`.

  ```yaml
  coverage:
    sections:
      005_parser/sql_parser.md#MineSQL の設計の要点:
        models: [parser/stages.md]
        support:
          - MySQL の AST のノードは
  ```

- `omit` lists the parts the site has decided to show on no page: the links to MySQL's source and manuals, and the details of MySQL's grammar file and of the tool that makes the parser, which a reader of MineSQL's specification does not need. It names them as `later` names them; `omit: true`, standing alone, counts the whole section so, and such a section is counted in neither the sections with a way nor those without one. `later` lists the parts with work left on them, and `omit` the parts with none.
  - `omit` only counts the parts: unlike `support`, it does not leave a part out of a page. A page leaves such a part out by not naming it in its texts (in `notes`, for example).
  - The build fails when words of `omit` name no one part, when `omit: true` has another key beside it, when a part of `omit` is also in `read`, `later`, `support`, `trim` or `reword`, and when the page shows it: by a table or a diagram `drawn` names (a flowchart also by a view), as a part of a section shown as written (`prose`), or as a text the page shows (a note, for example). The failure names the way: `<page> coverage <section> omit: <part> is shown by <way>`.

  ```yaml
  coverage:
    sections:
      005_parser/reference/sql_parser_spec.md#ステートメントの入口:
        models: [parser/statement-entry.md]
        omit:
          - MySQL の開始規則 `start_entry` は
          - "参照:"
          - start_entry
  ```

- `trim` lists the parts the page shows without their comparison with MySQL, named as `read` names them (a table or a diagram cannot be named). Wherever a page shows such a part as text, it leaves out the last parenthesis of the part whose words start with `MySQL` (the one that closes last), with the spaces before it: `ページサイズは 16 KB で固定 (MySQL は初期化時に 4 KB〜64 KB から選べる)` is shown as `ページサイズは 16 KB で固定`, and `… (MySQL はシステム変数) (SDR-0036)` as `… (SDR-0036)`. Between two full-width characters, the spaces after it go too: `システムユーザー (MySQL は b) にし` is shown as `システムユーザーにし`. A parenthesis in a code span is not one. The specification is not changed.
  - `trim` changes how the page writes a part it shows otherwise (as its text, such as a note, by a drawing `drawn` names, or as `read` says), not where the part goes: the parts shown, left for later, told by the tables of support, omitted and not assigned are counted as without it. A part the page takes as its text counts as shown when the page shows its text as the page writes it.
  - The description of a state of a state diagram is the part after the colon of its item (``名前 (`id`): 説明``): the page writes that part as text, not the item.
  - The build fails when a part of `trim` has no parenthesis that starts with `MySQL`, is also in `support` or in `later`, or is not a text the page writes: a part only drawings show (named in `read` or in `read` of `classes`), the item of a state, an item that starts with the title of a column of a section laid in two columns without `rows` (the page writes the column's title in its place), or a part other than a paragraph, an item or a heading (a code block). Such a failure reads `<page> coverage <section> trim: <part> is not a text the page writes`.

- `reword` lists the parts the page shows with words of their comparison with MySQL, or words that point to a document the reader cannot open from the page (one the site does not show, or one named by its file), left out or written as other words, each named as `read` names it (a table or a diagram cannot be named) with a list of those words. Words alone are left out with their spaces, as `trim` leaves out a parenthesis: `既定は MySQL と同じ 256 KiB` is shown as `既定は 256 KiB`, `MySQL と同じく、ディクショナリテーブルの並びの順に…` as `ディクショナリテーブルの並びの順に…`, and `… 開発時の診断にだけ使う (ideology.md)` as `… 開発時の診断にだけ使う`. Words with other words after a colon are written as those, which are plain words without a code span: `MineSQL も: MineSQL は` shows `MineSQL も字句解析器では…` as `MineSQL は字句解析器では…`. The specification is not changed.

  ```yaml
  coverage:
    sections:
      010_executor/executor.md#結合バッファ:
        models: [executor/hash-join.md]
        reword:
          既定は:
            - MySQL と同じ
      005_parser/reference/sql_parser_spec.md#構文エラー:
        models: [parser/lexical-errors.md]
        reword:
          MineSQL も字句解析器では:
            - MineSQL も: MineSQL は
  ```

  - `reword` changes how the page writes a part and is counted as `trim` is: a part the page takes as its text counts as shown when the page shows its text reworded.
  - A part cannot be in both `trim` and `reword`. A part whose last parenthesis goes too lists the parenthesis among its words (`- (MySQL はシステム変数)`).
  - The build fails when the text of a part of `reword` has one of its words not once (none, or more than once) or has words that start or end in a code span (a code span among the words is left out whole), when two of its words overlap, when a part is named twice, is also in `trim`, `support` or `later`, or is not a text the page writes (as for `trim`), and when two sections trim or reword one text in two ways (a page writes a text one way wherever it shows it).

- `finished` lists the documents whose every section is shown. The build and the tests fail when such a document has a section without a way, or a part neither shown nor in `later`, `support` or `omit`, and when `coverage` names a section the specification does not have or an empty list.
- `vp run coverage [<module directory>]` counts the sections with and without a way and their parts shown, left for later, told by the tables of support, omitted and not assigned, and lists the sections without a way and the parts left for later, told by the tables of support, omitted or not assigned. A section with `support: true` or `omit: true` is counted in neither the sections with a way nor those without one, and is listed apart with how many there are; its parts are counted as told by the tables of support, or as omitted.

### Structure: levels of zoom from the C4 model

The overview and the module pages zoom in step by step, using the abstractions of the [C4 model](https://c4model.com/).

| Level of the site | C4 abstraction                     | What it draws                                                         |
| ----------------- | ---------------------------------- | --------------------------------------------------------------------- |
| Overview          | Person, software system, container | The client, the server and the modules a statement passes             |
| Module            | Component                          | The parts inside one module (such as the parts of the storage engine) |

- A module is drawn at the container level because it is one leg of the journey, though it is not deployed on its own as a container of the C4 model is.
- The diagrams are written in the LikeC4 DSL, which lets a project define its own element kinds and levels.

### Flows and structure inside a module: UML

- Sequence diagrams follow the UML sequence diagram: messages between participants, with `loop`, `alt` and `opt` blocks. The site plays them message by message. The rows of a `loop` stay framed under its label before the play reaches them.
- Class diagrams follow the UML class diagram and are read as conceptual models: composition (a part that lives inside its whole), generalization (kinds of one thing), dependency (such as a request and its response) and association.
- Flowcharts show the steps of a process with decisions. The site plays them step by step.
- State diagrams follow the UML state machine diagram: states and the transitions between them, labeled by the events that cause them. The reader chooses a transition from the current state, and the current state moves along it.

### Byte layouts

- A table of the specification that lists the fields of a byte layout, with the size and meaning of each field (and its offset, when the table has one), is drawn as a strip of bytes, one cell per field.

### Bands

- A band is a row of cells laid along one unit (`byte`, `bit`, `char`, `page`, `fraction` or `item`), a cell as wide as its size in units. Bands under one another share the columns of the units, so that the same position is drawn at the same place. It is drawn from a model in `models/<module>/<name>.md` whose yaml block is under `band:`, and is placed among the page's diagrams at its first section of `from`. Its title is in `bands` of `texts/<module>.yaml`, keyed by the model's path under `models/`.

  ```yaml
  band:
    unit: byte
    perRow: 16
    rows:
      - table: 007_acl/acl.md#1
    above: [パスワードは]
    examples:
      - values:
          - cells: [salt]
            item: salt は 16 進数で
            split: " "
  ```

- `rows` lists the bands from the top. A band is the fields of a byte table of the module (`table`) or its own `cells`: `name`, `size` (a number, or a text such as `可変` for a size that is not one), `kind`, `pale`, `dashed`, `repeat`, `at` (the unit it starts at) and `text` (shown on hover and focus). A band may have a `name`, a `result` on its right and `chain` (an arrow from each cell to the next).
- `perRow` is the units of a line; a band longer than that goes on in the next line. `edges: true` writes the position at the edges of the cells.
- `kinds` names the kinds of cells, in the order of their colors (`<key>: { name, mark }`). A kind's name is written in its cells, and the legend lists the kinds with a `mark`.
- `brackets` marks a run of cells, from the cell `from` to the cell `to`, or between two positions (`at`) on the band `row`. `side` is `above` (when left out) or `below`; `style` is `bracket` (when left out), `fill` or `label`.
- `links` draws a line from a cell to a cell of the band next to it, or an arc between two cells of one band. A cell is named by its name, or `<band name> > <cell name>` when two bands have it.
- `examples` lists what the bands show, chosen by the reader when there are more than one (each then needs a `name`): `values`, the cells it lights (`lit`), more `brackets` and `links`, its `result`, and bands of its own (`rows`) when its cells differ. The values are taken from the specification, not written in the model: the `code`-th code span (1 when left out) of the one item of the model's sections that starts with `item`, cut at each `split` (into characters when left out), one value for each unit (each cell for `fraction`) of the cells from the first to the last of `cells`.
- `above` lists the first words of the items of the model's sections shown above the bands, such as the assumptions of an example.
- The build fails when a band cannot be placed: a cell, a band or a byte table that is not there, values that do not fill their cells, an item that no one item starts with, a link between cells on no line together, or a code span in the words of the model that is in no code span of its sections.

### Tools

| Tool                       | Used for                                                                                |
| -------------------------- | --------------------------------------------------------------------------------------- |
| TypeScript, React          | The site                                                                                |
| Vite+ (`vp`)               | Development server, build, tests, formatting and linting                                |
| LikeC4                     | The structure diagrams and their manual layouts                                         |
| draw.io                    | Arranging the structure diagrams by hand (imported with `vp run layout:import`)         |
| mermaid                    | Reading the diagrams of the specification and drawing the flowcharts and class diagrams |
| mdast (micromark with GFM) | Reading the Markdown of the specification                                               |
| YAML                       | The words of the pages                                                                  |

## Review

`vp run review` runs, one after another, the checks a change has to pass, shows the output of each check that fails, and fails when any check fails:

1. The format (`vp fmt --check`).
2. The types and the lint (`vp run check`).
3. The tests (`vp run test`). They also check the code:
   - A file of the code (`.ts`, `.tsx` or `.css`, but a test) has at most 250 lines. The files that had more when the limit began to be checked may not grow past their ceilings in `review/code-lines.test.ts`. A ceiling is the lines its file has: lower it when the file shrinks, and remove it when the file is gone or has no more than 250 lines.
   - The code (its comments, the names of the tests, and the words of the pages and of the parts every page shares in the YAML files of `texts/`, with their comments) writes none of the words in `review/code-words.test.ts`: the words of the plans of the work, and the names of products other than MySQL, MineSQL and the tools the site uses. Add a word to the list there to reject it.
4. The build (`vp run build`).
5. The pages in a browser (`node scripts/review-pages.ts`, run only when the build passed). It serves what the build made in `dist/` on a free port and opens each page in the Google Chrome installed on the machine, without a window, through playwright-core. From each page it moves by the links of the sidebar to the next page and from there to the overview. It fails on an error written to the console, on an exception nothing caught, and on a page that, reached by a link, shows other headings than when it is opened by itself, such as the parts of the page before left on it. It lists, even when it passes, the resources that could not be loaded, which it does not fail on.

Then it lists what the working tree changes from the merge base with `main` (`git merge-base HEAD main`), which it does not fail on: the pages whose words changed and the model of the structure diagrams if it changed (`diagrams.txt`), with how many lines were added and removed, and the groups of the specification whose counts of `vp run coverage` changed, with the counts before and after. The words of a page are its title, its purpose and the words of its drawings, tables and notes, one line for each under the key the page keeps them by (`review/page-words.ts`). The titles and the descriptions of the elements of the structure diagrams and the words of their relations are not kept by the pages but by the model LikeC4 draws the diagrams from (`.generated/minesql.c4`), which is compared whole, with its styles and views, as `diagrams.txt`. The differences in full are written to `.review/merge-base.diff`. The merge base is built in a worktree under the temporary directory of the OS, which is removed afterwards. When it cannot compare the working tree with the merge base, such as outside a git repository or without a branch `main`, it writes why, and the last line says so (`Review passed: 5 checks in … s, but the words of the pages and the counts of coverage were not compared with the merge base`), which it does not fail on either.
