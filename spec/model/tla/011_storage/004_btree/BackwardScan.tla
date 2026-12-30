---------------------------- MODULE BackwardScan ----------------------------
\* A scan towards smaller keys and an operation that splits and merges leaf nodes, for two threads.
\* A quoted name (e.g. "rules.merge-left") is the item of the model of the B+Tree that a definition describes.
\* The writer inserts and deletes no record, so a record that moves to another node is never confused with a new or a deleted one.
EXTENDS Integers, FiniteSets, Sequences

CONSTANTS
    Pages,          \* the pages that a leaf node can use, as 1..n
    Keys,           \* the keys, as 1..n
    InitialSplit,   \* the first leaf node holds the keys up to this one, the second leaf node holds the others
    MaxChanges,     \* the number of changes that the writer makes
    CountOnRight,   \* whether the merge follows "rules.page-modify-count#rows.右の兄弟ノードへのマージと、右の兄弟ノードの先頭への挿入 (右の兄弟ノードのページ)"
    RecheckLeft     \* whether "rules.scan-backward-recheck-left" holds

NoPage == 0

VARIABLES
    order,      \* the leaf nodes in use, from left to right (the linked list of the leaf nodes)
    recs,       \* the keys that each page holds
    count,      \* the modify count of each page
    changes,    \* the number of changes made so far
    pc,         \* what the scan does next
    pos,        \* the position that the scan stored
    left,       \* the left sibling node that the scan read before it takes the latches
    seen        \* the keys that the scan returned, in the order it returned them

vars == <<order, recs, count, changes, pc, pos, left, seen>>
writerVars == <<order, recs, count, changes>>

Max(S) == CHOOSE x \in S : \A y \in S : y <= x
Min(S) == CHOOSE x \in S : \A y \in S : x <= y
InUse == {order[i] : i \in DOMAIN order}
Index(p) == CHOOSE i \in DOMAIN order : order[i] = p
LeftOf(p) == IF Index(p) = 1 THEN NoPage ELSE order[Index(p) - 1]
AllKeys == UNION {recs[p] : p \in InUse}
PageOf(k) == CHOOSE p \in InUse : k \in recs[p]
Without(s, i) == SubSeq(s, 1, i - 1) \o SubSeq(s, i + 1, Len(s))
InsertAfter(s, i, x) == SubSeq(s, 1, i) \o <<x>> \o SubSeq(s, i + 1, Len(s))

----------------------------------------------------------------------------
\* The scan. It holds no latch between two steps, so the writer runs between any two of them.

\* "rules.save-position", "rules.save-key-and-page": the scan stores the relation, the key, the page and the modify count
Store(rel, k, p) == [rel |-> rel, key |-> k, page |-> p, count |-> count[p]]

Return(k) ==
    /\ seen' = Append(seen, k)
    /\ pos' = Store("on", k, PageOf(k))
    /\ pc' = "restore"
    /\ left' = NoPage

Finish == pc' = "done" /\ UNCHANGED <<pos, left, seen>>

ReturnMaxOf(S) == IF S = {} THEN Finish ELSE Return(Max(S))

\* "flows.restore-position#steps.compare-modify-count"
Unchanged(q) == count[q.page] = q.count

Begin == pc = "begin" /\ ReturnMaxOf(AllKeys) /\ UNCHANGED writerVars

\* "flows.restore-position", "rules.restore-search-mode#rows.レコードの上": a stored position on a record is used as it is, or the stored key is searched with LE
\* No record is deleted, so LE always finds the record of the stored key
\* The search when the latch of the stored block is not free at once is left out: with an unchanged modify count, it finds the same record in the same page
RestoreOnRecord ==
    /\ pc = "restore" /\ pos.rel = "on"
    /\ LET page == IF Unchanged(pos) THEN pos.page ELSE PageOf(pos.key)
           smaller == {k \in recs[page] : k < pos.key} IN
       IF smaller # {}
       THEN Return(Max(smaller))
       ELSE \* "rules.save-position#rows.下端レコード", "flows.scan-backward#steps.save"
            /\ pos' = Store("before", Min(recs[page]), page)
            /\ pc' = "readLeft"
            /\ UNCHANGED <<left, seen>>
    /\ UNCHANGED writerVars

\* "rules.restore-search-mode#rows.レコードの前": the stored key is searched with L
\* L ends at the infimum of a node other than the leftmost one only when the first record of the node was deleted, which the writer does not do
SearchAgain == ReturnMaxOf({k \in AllKeys : k < pos.key})

\* "rules.scan-backward-latch-left-first": the left leaf node is latched first, so its page number is read before the two latches are taken
\* "rules.scan-backward-read-left", "rules.scan-backward-count-changed": the count is compared under the latch that the page number is read under
ReadLeft ==
    /\ pc = "readLeft"
    /\ IF Unchanged(pos)
       THEN left' = LeftOf(pos.page) /\ pc' = "latchBoth" /\ UNCHANGED <<pos, seen>>
       ELSE SearchAgain
    /\ UNCHANGED writerVars

\* "flows.scan-backward#steps.restore", "flows.scan-backward#steps.move-left": with both latches, the position is restored and the scan moves to the
\* last record of the left leaf node
LatchBoth ==
    /\ pc = "latchBoth"
    /\ IF Unchanged(pos) /\ (RecheckLeft => LeftOf(pos.page) = left)
       THEN IF left = NoPage THEN Finish ELSE ReturnMaxOf(recs[left])
       ELSE SearchAgain
    /\ UNCHANGED writerVars

Scan == Begin \/ RestoreOnRecord \/ ReadLeft \/ LatchBoth

----------------------------------------------------------------------------
\* The writer. Each change holds the X latches of the leaf node and its two siblings
\* ("rules.latch-by-operation#rows.分割やマージを伴う挿入・削除 (悲観モード)"), so it is one step.

Change == changes < MaxChanges /\ changes' = changes + 1 /\ UNCHANGED <<pc, pos, left, seen>>

\* "rules.merge-right": all records move to the front of the right sibling node, and the page of the node is freed
\* "rules.page-modify-count#rows.ページを解放する": freeing a page increments its modify count
MergeRight(i) ==
    /\ Change /\ i < Len(order)
    /\ LET p == order[i] r == order[i + 1] IN
       /\ recs' = [recs EXCEPT ![p] = {}, ![r] = @ \cup recs[p]]
       /\ count' = [count EXCEPT ![p] = @ + 1, ![r] = @ + (IF CountOnRight THEN 1 ELSE 0)]
       /\ order' = Without(order, i)

\* "rules.merge-left": all records move to the end of the left sibling node, which removes no record from it
MergeLeft(i) ==
    /\ Change /\ i > 1
    /\ LET p == order[i] l == order[i - 1] IN
       /\ recs' = [recs EXCEPT ![p] = {}, ![l] = @ \cup recs[p]]
       /\ count' = [count EXCEPT ![p] = @ + 1]
       /\ order' = Without(order, i)

\* "rules.split-direction", "rules.page-modify-count#rows.レコードを消す": moving the records to a new node on either side removes them from the node
\* "rules.page-modify-count#rows.ページを新しく作る": making the page of the new node increments its modify count
\* Any record but the first can be the first one of the right node, which covers every split that moves records
Split(i, q, k, isNewOnLeft) ==
    /\ Change /\ q \notin InUse
    /\ LET p == order[i] moved == {x \in recs[p] : IF isNewOnLeft THEN x < k ELSE x >= k} IN
       /\ k \in recs[p] /\ moved # {} /\ moved # recs[p]
       /\ recs' = [recs EXCEPT ![p] = @ \ moved, ![q] = moved]
       /\ count' = [count EXCEPT ![p] = @ + 1, ![q] = @ + 1]
       /\ order' = InsertAfter(order, IF isNewOnLeft THEN i - 1 ELSE i, q)

Write == \E i \in DOMAIN order :
    \/ MergeRight(i)
    \/ MergeLeft(i)
    \/ \E q \in Pages, k \in Keys, isNewOnLeft \in BOOLEAN : Split(i, q, k, isNewOnLeft)

----------------------------------------------------------------------------
Init ==
    /\ order = <<1, 2>>
    /\ recs = [p \in Pages |-> IF p = 1 THEN {k \in Keys : k <= InitialSplit}
                               ELSE IF p = 2 THEN {k \in Keys : k > InitialSplit} ELSE {}]
    /\ count = [p \in Pages |-> 0]
    /\ changes = 0
    /\ pc = "begin"
    /\ pos = [rel |-> "none", key |-> 0, page |-> NoPage, count |-> 0]
    /\ left = NoPage
    /\ seen = <<>>

Next == Scan \/ Write
Spec == Init /\ [][Next]_vars

----------------------------------------------------------------------------
\* "rules.scan-backward-reads-moved". No step adds or removes a key, so the scan must return every key once, from the largest to the smallest.
ScanReturnsEveryKey ==
    pc = "done" => seen = [i \in 1..Cardinality(Keys) |-> Max(Keys) + 1 - i]

\* The scan can always go on until it is done. Without this, a scan that stops on the way would break no property.
ScanGoesOn == pc # "done" => ENABLED Scan

\* The writer keeps the keys in order over the leaf nodes, which the search by a key takes for granted.
KeysInOrder ==
    \A i, j \in DOMAIN order : i < j => \A a \in recs[order[i]], b \in recs[order[j]] : a < b
=============================================================================
