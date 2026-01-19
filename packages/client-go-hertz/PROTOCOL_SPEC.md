# Durable Streams Protocol Specification - Go Implementation

This document describes the protocol implementation details for the Go client using cloudwego/hertz.

## Protocol Overview

The Durable Streams Protocol is an HTTP-based protocol for creating, appending to, and reading from durable, append-only byte streams.

### Core Concepts

1. **Stream**: A URL-addressable, append-only byte sequence
2. **Offset**: Opaque, lexicographically sortable position token
3. **Content-Type**: MIME type set at stream creation
4. **Tail Offset**: Position immediately after the last byte

### HTTP Operations

| Operation | Method | Endpoint | Description |
|-----------|--------|----------|-------------|
| Create | PUT | `{stream-url}` | Create stream (idempotent) |
| Append | POST | `{stream-url}` | Append bytes |
| Read | GET | `{stream-url}?offset=X` | Read from offset |
| Live Read | GET | `{stream-url}?offset=X&live=long-poll` | Long-poll for updates |
| SSE Read | GET | `{stream-url}?offset=X&live=sse` | Server-Sent Events |
| Delete | DELETE | `{stream-url}` | Delete stream |
| Head | HEAD | `{stream-url}` | Get metadata |

### Protocol Headers

#### Request Headers

| Header | Operation | Description |
|--------|-----------|-------------|
| `Content-Type` | PUT, POST | Stream/data content type |
| `Stream-TTL` | PUT | Time-to-live in seconds |
| `Stream-Expires-At` | PUT | Absolute expiry (RFC3339) |
| `Stream-Seq` | POST | Writer sequence number |
| `Producer-Id` | POST | Idempotent producer ID |
| `Producer-Epoch` | POST | Producer epoch number |
| `Producer-Seq` | POST | Per-batch sequence number |

#### Response Headers

| Header | Description |
|--------|-------------|
| `Stream-Next-Offset` | Next offset for reading |
| `Stream-Up-To-Date` | Client has caught up |
| `Stream-Cursor` | CDN collapsing cursor |
| `ETag` | Entity tag for caching |
| `Producer-Epoch` | Echoed/current epoch |
| `Producer-Seq` | Accepted sequence |
| `Producer-Expected-Seq` | Expected seq on 409 |
| `Producer-Received-Seq` | Received seq on 409 |

### Special Offsets

- **`-1`**: Stream beginning
- **`now`**: Current tail position

### Response Codes

| Code | Meaning |
|------|---------|
| 200 | Success |
| 201 | Created |
| 204 | No content / Duplicate |
| 304 | Not modified |
| 400 | Bad request |
| 403 | Stale epoch (zombie fencing) |
| 404 | Not found |
| 409 | Conflict (config/seq mismatch) |
| 410 | Offset before retention |
| 429 | Rate limited |

### JSON Mode

For `application/json` streams:
- Message boundaries preserved
- Arrays flattened one level for batching
- GET returns JSON array of messages
- Empty arrays rejected on POST

### Idempotent Producer Semantics

Exactly-once writes using:
1. **Producer-Id**: Stable client identifier
2. **Producer-Epoch**: Incremented on restart
3. **Producer-Seq**: Per-batch sequence (starts at 0 each epoch)

Validation flow:
```
if epoch < server.epoch: return 403 (stale)
if epoch > server.epoch:
  if seq != 0: return 400 (new epoch must start at 0)
  accept, update epoch
if seq <= server.lastSeq: return 204 (duplicate)
if seq == server.lastSeq + 1: accept
if seq > server.lastSeq + 1: return 409 (gap)
```

### CDN/Caching

- Cursor-based request collapsing
- 20-second default intervals
- `Cache-Control: public, max-age=60, stale-while-revalidate=300`
- ETag support with `If-None-Match` / 304

### SSE Format

```
event: data
data: [message content]

event: control
data: {"streamNextOffset":"X","streamCursor":"Y","upToDate":true}
```

Server closes SSE connections ~60 seconds for CDN collapsing.
