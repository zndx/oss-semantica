---
title: "Lattice API"
description: "Typed Explorer RPCs on the lattice port. Peers authenticate to the lattice, not to Semantica."
icon: "share-nodes"
---

`semantica-signals` serves `zndx.semantica.v1` on the same lattice port as Engine, OIP, and `zndx.agent.v1.Agents`. The canonical proto is `proto/zndx/semantica/v1/` in signals-protocol (`specification/protocol/semantica_grpc.md`). This tree matches those bytes so the server can build. A product process talks only to its own engine. That engine dials this port. It does not receive a Semantica credential: no API key, no session cookie, and no `zndx` password. The peer authenticates only to the lattice. This engine is the process that calls `semantica-server`.

An agenda attachment with `uri` `semantica://markdown/context-node` or `semantica://markdown/agent-memory` names a markdown resource. `name` is the resource id. The engine that opens the item calls `Markdown.Read`.

## What a peer does not hold

The lab key stays on the two local processes. It is not in the peer contract, and a peer should not call the HTTP process with it. Login, logout, and session routes stay on HTTP so a peer cannot submit the `zndx` password. `POST /api/agent/runs` is the browser proxy onto `Agents/Run`. Peers call `Agents/Run` on the lattice port instead.

`GetHealth`, `GetInfo`, and `Build` are unauthenticated on `semantica-server`. They do not require `x-signals-project`. `GetHealth` reads `GET /health`. `GetInfo` reads `GET /api/info`, including `capabilities.agent_memory` from the nested `capabilities` object. `Build` posts to `POST /build`, accepts the body, and does not write the graph.

## Services on this port

The registrar loads each of these once: Analytics, Annotations, Decisions, Enrichment, Graph, Info, Markdown, Memories, Ontology, Provenance, Sparql, Temporal, Transfer, and Vocabulary. `Watch` is a method on `Graph`, not a second service.

Reads forward the caller metadata the peer sent. Mutations that write the graph or a process-local store require `x-signals-project`. The engine stamps that identity onto the write. The peer does not set it with a Semantica password or a session cookie.
