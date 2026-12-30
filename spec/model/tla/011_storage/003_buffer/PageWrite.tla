----------------------------- MODULE PageWrite -----------------------------
\* The page of one block is written while a mini-transaction changes it, and the block is reused for another page.
\* A quoted name (e.g. "rules.pin") is the item of the model of the buffer pool that a definition describes.
\* The redo log and the doublewrite files are left out, because no crash happens here.
\* The X latch that a thread holds while it reads a page into the block is left out, because the read is one step.
\* A write from the tail of the LRU list is left out, because it takes the latch as a single page flush does.
\* No item states what MySQL does under the mutex of the block, which two definitions take as one step (ChooseSingle, Clean).
EXTENDS Integers

CONSTANTS
    MaxChanges,         \* the number of changes that the mini-transactions make
    CleanBeforeRelease, \* whether the block becomes clean before the SX latch is released
    StateBeforeWait     \* whether a write from the flush list sets the I/O state before it waits for the SX latch

NoPage == 0
Pages == {1, 2}
Writers == {"list", "single"}   \* a write from the flush list, and a single page flush

VARIABLES
    page,       \* the page in the block
    mem,        \* the version of the page in the block
    dirty,      \* whether the block is dirty, which is also whether the block is in the flush list
    writing,    \* whether the I/O state of the block is "being written"
    pin,        \* the pin of the block
    latch,      \* the thread that holds the X latch or the SX latch of the block, or "none" (the two latches exclude each other)
    disk,       \* the version of each page in the data file
    newest,     \* the version that the last change of each page made
    changes,    \* the number of changes made so far
    mtr,        \* what the mini-transaction does next
    pc,         \* what each writer does next
    copy        \* the page and the version that each writer writes to the data file

vars == <<page, mem, dirty, writing, pin, latch, disk, newest, changes, mtr, pc, copy>>

----------------------------------------------------------------------------
\* The mini-transaction

\* "rules.pin"
Fix ==
    /\ mtr = "idle" /\ changes < MaxChanges /\ page # NoPage
    /\ pin' = pin + 1 /\ mtr' = "fixed"
    /\ UNCHANGED <<page, mem, dirty, writing, latch, disk, newest, changes, pc, copy>>

\* "rules.latch-mode"
LatchX ==
    /\ mtr = "fixed" /\ latch = "none"
    /\ latch' = "mtr" /\ mtr' = "latched"
    /\ UNCHANGED <<page, mem, dirty, writing, pin, disk, newest, changes, pc, copy>>

\* "flows.modify-page#steps.change"
ChangePage ==
    /\ mtr = "latched"
    /\ mem' = mem + 1 /\ newest' = [newest EXCEPT ![page] = mem + 1]
    /\ changes' = changes + 1 /\ mtr' = "changed"
    /\ UNCHANGED <<page, dirty, writing, pin, latch, disk, pc, copy>>

\* "rules.first-modification": the block enters the flush list only when it was not dirty. "rules.latch-release": the latch of a changed block is held until then
Commit ==
    /\ mtr = "changed"
    /\ dirty' = TRUE /\ latch' = "none" /\ pin' = pin - 1 /\ mtr' = "idle"
    /\ UNCHANGED <<page, mem, writing, disk, newest, changes, pc, copy>>

----------------------------------------------------------------------------
\* The writers

\* "rules.flush-latch-wait": a write from the flush list waits for the SX latch
ChooseFromList ==
    /\ pc["list"] = "idle" /\ dirty /\ ~writing
    /\ writing' = StateBeforeWait
    /\ pc' = [pc EXCEPT !["list"] = "waiting"]
    /\ UNCHANGED <<page, mem, dirty, pin, latch, disk, newest, changes, mtr, copy>>

\* "rules.flush-latch"
LatchAfterWait ==
    /\ pc["list"] = "waiting" /\ latch = "none"
    /\ latch' = "list" /\ writing' = TRUE
    /\ pc' = [pc EXCEPT !["list"] = "copy"]
    /\ UNCHANGED <<page, mem, dirty, pin, disk, newest, changes, mtr, copy>>

\* "rules.flush-latch-wait": a single page flush skips a fixed block and a block whose SX latch is not free
\* MySQL holds the mutex of the block from the test of the block until the I/O state is set, so no other thread chooses the block in between
ChooseSingle ==
    /\ pc["single"] = "idle" /\ dirty /\ ~writing /\ pin = 0 /\ latch = "none"
    /\ latch' = "single" /\ writing' = TRUE
    /\ pc' = [pc EXCEPT !["single"] = "copy"]
    /\ UNCHANGED <<page, mem, dirty, pin, disk, newest, changes, mtr, copy>>

\* "flows.write-page"
CopyPage(w) ==
    /\ pc[w] = "copy"
    /\ copy' = [copy EXCEPT ![w] = [page |-> page, version |-> mem]]
    /\ pc' = [pc EXCEPT ![w] = "write"]
    /\ UNCHANGED <<page, mem, dirty, writing, pin, latch, disk, newest, changes, mtr>>

\* "flows.write-page#steps.write-data"
WriteFile(w) ==
    /\ pc[w] = "write"
    /\ disk' = [disk EXCEPT ![copy[w].page] = copy[w].version]
    /\ pc' = [pc EXCEPT ![w] = IF CleanBeforeRelease THEN "clean" ELSE "release"]
    /\ UNCHANGED <<page, mem, dirty, writing, pin, latch, newest, changes, mtr, copy>>

\* "rules.clean-after-write"
\* No item states when the I/O state goes back. MySQL sets it back right after the block leaves the flush list, under the mutex of the block
Clean(w) ==
    /\ pc[w] = "clean"
    /\ dirty' = FALSE /\ writing' = FALSE
    /\ pc' = [pc EXCEPT ![w] = IF CleanBeforeRelease THEN "release" ELSE "idle"]
    /\ UNCHANGED <<page, mem, pin, latch, disk, newest, changes, mtr, copy>>

\* "rules.clean-after-write": the SX latch is released after the block is clean and out of the flush list
Release(w) ==
    /\ pc[w] = "release"
    /\ latch' = "none"
    /\ pc' = [pc EXCEPT ![w] = IF CleanBeforeRelease THEN "idle" ELSE "clean"]
    /\ UNCHANGED <<page, mem, dirty, writing, pin, disk, newest, changes, mtr, copy>>

----------------------------------------------------------------------------
\* The reuse of the block

\* "rules.evictable"
Evict ==
    /\ page # NoPage /\ pin = 0 /\ ~dirty /\ ~writing
    /\ page' = NoPage
    /\ UNCHANGED <<mem, dirty, writing, pin, latch, disk, newest, changes, mtr, pc, copy>>

\* "flows.request-page#steps.read"
Read(p) ==
    /\ page = NoPage
    /\ page' = p /\ mem' = disk[p]
    /\ UNCHANGED <<dirty, writing, pin, latch, disk, newest, changes, mtr, pc, copy>>

----------------------------------------------------------------------------
Init ==
    /\ page = 1 /\ mem = 0 /\ dirty = FALSE /\ writing = FALSE /\ pin = 0 /\ latch = "none"
    /\ disk = [p \in Pages |-> 0] /\ newest = [p \in Pages |-> 0] /\ changes = 0
    /\ mtr = "idle" /\ pc = [w \in Writers |-> "idle"]
    /\ copy = [w \in Writers |-> [page |-> NoPage, version |-> 0]]

Mtr == Fix \/ LatchX \/ ChangePage \/ Commit
Next ==
    \/ Mtr
    \/ ChooseFromList \/ LatchAfterWait \/ ChooseSingle
    \/ \E w \in Writers : CopyPage(w) \/ WriteFile(w) \/ Clean(w) \/ Release(w)
    \/ Evict \/ \E p \in Pages : Read(p)
Spec == Init /\ [][Next]_vars

----------------------------------------------------------------------------
\* The newest version of a page is in the data file, or in the block, which is then dirty or about to become dirty at the commit.
NoChangeIsLost ==
    \A p \in Pages :
        \/ disk[p] = newest[p]
        \/ page = p /\ mem = newest[p] /\ (dirty \/ mtr = "changed")

\* While a writer that has the latch copies and writes the page, the block holds a page and is still dirty.
WritesOnlyDirtyPage == \A w \in Writers : pc[w] \in {"copy", "write"} => page # NoPage /\ dirty
=============================================================================
