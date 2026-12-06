https://ren-yamanashi.github.io/minesql/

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
