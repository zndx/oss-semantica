---
title: "Lattice API"
description: "Typed Explorer RPCs on the lattice port. Peers authenticate to the lattice, not to Semantica."
icon: "share-nodes"
---

`semantica-signals` serves `zndx.semantica.v1` on the same lattice port as Engine, OIP, and `zndx.agent.v1.Agents`. A federated peer dials that port. It does not receive a Semantica credential: no API key, no session cookie, and no `zndx` password. The peer authenticates only to the lattice. The engine is the process that calls `semantica-server`.

## What a peer does not hold

The lab key stays on the two local processes. It is not in the peer contract, and a peer should not call the HTTP process with it. Login, logout, and session routes stay on HTTP so a peer cannot submit the `zndx` password. `POST /api/agent/runs` is the browser proxy onto `Agents/Run`. Peers call `Agents/Run` on the lattice port instead.

`GetHealth`, `GetInfo`, and `Build` are unauthenticated on `semantica-server`. They do not require `x-signals-project`. `GetHealth` reads `GET /health`. `GetInfo` reads `GET /api/info`, including `capabilities.agent_memory` from the nested `capabilities` object. `Build` posts to `POST /build`, accepts the body, and does not write the graph.

## Services on this port

Each service is one module under `semantica/signals/api_grpc/services`. The registrar loads each of these once. `Watch` is a method on `Graph`, not a second service.

- `Info` — `GetHealth`, `GetInfo`, and `Build`.
- `Graph` — node and edge reads, path, search, distance, semantic neighborhood, stats, and `Watch`. `Watch` is the one `/ws/graph-updates` socket, fanned out to at most 64 subscribers, with a 30s heartbeat.
- `Decisions` — list, causal distance, precedents, chain, explain, record, link, and compliance.
- `Ontology` — registry, load, search, SKOS, alignments, health, SHACL, drafts, proposals, and versions.
- `Vocabulary` — schemes, concepts, hierarchy, and import.
- `Temporal` — snapshot, diff, patterns, bounds, and distance history.
- `Analytics` — metrics and validation. `partial` is HTTP 207, not a JSON field.
- `Enrichment` — extract, link prediction, dedup, reason, and merge.
- `Annotations` — list, create, and delete.
- `Memories` — list. Unavailable when agent memory is off.
- `Provenance` — lineage and the report download.
- `Sparql` — execute. Query errors stay in the body.
- `Markdown` — read and apply. `kind` and `id` stay nested under `resource`.
- `Transfer` — import, export, and distance-enriched export.

Reads forward lattice caller metadata when the peer sends it. Mutations that write the graph or a process-local store require `x-signals-project`. The engine stamps that identity onto the write. The peer does not set it with a Semantica password or a session cookie.
