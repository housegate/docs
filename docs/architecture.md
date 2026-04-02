# ClickHouse TCP Proxy — System Design Document

> **Status**: Draft
> **Author**: Chen
> **Date**: 2026-04-01
> **Language**: Go

---

## 1. Overview

### 1.1 Motivation

We need a TCP-level ClickHouse proxy deployed per-shard (sidecar model) that sits between clients and ClickHouse replicas, providing transparent protocol proxying with advanced capabilities: AST-based SQL rewriting, dynamic plugin middleware, multi-shard cluster awareness, and fine-grained traffic control. Each shard runs its own proxy instance; cross-shard coordination is handled via optional peer discovery.

Existing solutions (chproxy, ProxySQL, etc.) either lack native TCP protocol support or have architectural limitations that prevent them from meeting our requirements. See §2 for detailed comparison.

### 1.2 Goals

- **G1**: Transparent TCP proxy — clients connect using native ClickHouse protocol (port 9000) without driver modifications
- **G2**: Multi-shard cluster management — route queries across shards with health checking and failover
- **G3**: Dynamic plugin framework — extensible middleware chain (auth, signing, rate limiting, concurrency control, query engine selection, metrics, audit, etc.)
- **G4**: Production-grade — low latency overhead (<1ms p99 for proxy hop), high throughput, graceful degradation
- **G5**: Full SQL parsing and rewriting — AST-based query rewriting and transformation via pluggable backend (gRPC RewriterService or statically embedded)

### 1.3 Non-Goals (v1)

- HTTP protocol proxying (focus on native TCP; HTTP can be added later)
- Query result caching (can be added as a plugin in v2)
- Cross-shard JOIN execution (the proxy routes and rewrites, but distributed JOIN execution is delegated to ClickHouse)

---

## 2. Existing Solutions Comparison

| Feature | chproxy | ProxySQL | clickhouse-go | Built-in (Distributed) | **Ours** |
|---|---|---|---|---|---|
| Native TCP protocol | ❌ HTTP only | ❌ MySQL wire → CH translation | ✅ Client only | ✅ Native | ✅ |
| Multi-shard routing | ❌ | ✅ (MySQL-style) | ❌ | ✅ | ✅ |
| SQL rewriting | ❌ | ✅ regex-based | ❌ | ❌ | ✅ AST-based (via gRPC) |
| Plugin/middleware | ❌ hardcoded | ❌ hardcoded | ❌ | ❌ | ✅ dynamic |
| Auth mapping | ✅ | ✅ | ❌ | ❌ | ✅ |
| Rate limiting | ✅ | ✅ | ❌ | ❌ | ✅ |
| Concurrency control | ✅ per-user | ✅ | ❌ | ❌ | ✅ per-user/cluster |
| Dynamic config reload | ✅ | ✅ | ❌ | ❌ | ✅ |
| Connection pooling | ✅ | ✅ | ✅ | N/A | ✅ |
| Health checking | ✅ | ✅ | ❌ | Heartbeat | ✅ |

### 2.1 Why Not chproxy?

chproxy is the most mature ClickHouse proxy, but it is **HTTP-only**. The native TCP protocol is fundamentally different — it's a stateful, bidirectional binary streaming protocol with column-level compression. Retrofitting TCP support into chproxy's architecture would essentially be a rewrite (see chproxy issue #287). Additionally, chproxy has no plugin system — features like auth, rate limiting, and caching are hardcoded.

### 2.2 Why Not ProxySQL?

ProxySQL's ClickHouse support works by **translating MySQL wire protocol to ClickHouse text protocol**. This means: no prepared statements, no compression, no native block streaming. It's a protocol translation layer, not a native proxy. SQL rewriting is regex-based which is fragile for complex patterns.

### 2.3 Why Not Built-in Distributed Tables?

ClickHouse's built-in distributed tables handle cross-shard scatter-gather well but provide no proxy-level features: no per-query auth mapping, no rate limiting, no SQL rewriting, no middleware hooks, no multi-tenant isolation.

### 2.4 Reference: clickhouse-go

The `clickhouse-go` v2 driver (with `ch-go` low-level codec) is the best reference implementation for the native TCP protocol. We'll reference its codec layer for protocol parsing, particularly: VarUInt encoding, block serialization, column-level compression (LZ4/ZSTD), and version negotiation.

---

## 3. Architecture Overview

### 3.1 Deployment Model: Per-Shard Proxy

Each shard has its own dedicated clickhouse-proxy instance (sidecar pattern). Clients connect to the proxy rather than directly to ClickHouse nodes. This design provides clear fault isolation — a misbehaving shard's proxy does not affect other shards — and allows per-shard configuration (different rewrite rules, rate limits, etc.).

```
                        ┌─── Shard 1 ──────────────────────────┐
                        │                                      │
  Clients ─────────────►│  ┌─────────────────────────────┐     │
  (native proto)        │  │   clickhouse-proxy (inst 1) │     │
                        │  │                             │     │
                        │  │  Listener ► Plugin Chain    │     │
                        │  │     │         │             │     │
                        │  │     ▼         ▼             │     │
                        │  │  Codec    SQL Rewrite       │     │
                        │  │     │     (AST-based)       │     │
                        │  │     ▼         │             │     │
                        │  │  Pool Mgr ◄───┘             │     │
                        │  └────┬────────────────────────┘     │
                        │       │                              │
                        │       ▼                              │
                        │  ┌──────────┐  ┌──────────┐          │
                        │  │ Replica1 │  │ Replica2 │          │
                        │  │ (CH)     │  | (CH)     │          │
                        │  └──────────┘  └──────────┘          │
                        └──────────────────────────────────────┘

                        ┌─── Shard 2 ──────────────────────────┐
                        │                                      │
  Clients ─────────────►│  ┌─────────────────────────────┐     │
                        │  │   clickhouse-proxy (inst 2) │     │
                        │  │         ...                 │     │
                        │  └────┬────────────────────────┘     │
                        │       ▼                              │
                        │  ┌──────────┐  ┌──────────┐          │
                        │  │ Replica1 │  │ Replica2 │          │
                        │  └──────────┘  └──────────┘          │
                        └──────────────────────────────────────┘

                        ┌─── Shard N ──────────────────────────┐
                        │       ...  (same pattern)            │
                        └──────────────────────────────────────┘
```

### 3.2 Cross-Shard Topology (Optional)

When clients need to access multiple shards, they connect to any proxy instance. The proxy can optionally maintain awareness of peer proxy instances for cross-shard routing:

```
                    ┌──────────────────────────────────────┐
                    │          Control Plane (optional)    │
                    │  Config Center (node/etcd/consul)    │
                    │  Shard topology, routing rules       │
                    └──────┬───────────┬───────────┬───────┘
                           │           │           │
                    ┌──────▼──┐ ┌──────▼──┐ ┌──────▼──┐
                    │ Proxy 1 │ │ Proxy 2 │ │ Proxy N │
                    │ (Shard1)│ │ (Shard2)│ │ (ShardN)│
                    └────┬────┘ └────┬────┘ └────┬────┘
                         │           │           │
                    ┌────▼────┐ ┌────▼────┐ ┌────▼────┐
                    │ CH      │ │ CH      │ │ CH      │
                    │ Shard 1 │ │ Shard 2 │ │ Shard N │
                    └─────────┘ └─────────┘ └─────────┘
```

### 3.3 Core Modules

| Module | Responsibility |
|---|---|
| **Listener & Codec** | Accept TCP connections, parse/serialize ClickHouse native protocol messages |
| **Plugin Chain** | Ordered middleware pipeline (auth → sign → rate-limit → rewrite → engine → metrics → audit ...) |
| **Router** | Route to replicas within the shard; optionally forward to peer proxies for cross-shard |
| **SQL Rewrite Engine** | AST-based SQL parsing, transformation, and rewriting |
| **Connection Pool Manager** | Maintain and manage backend connections to local shard replicas |
| **Health Checker** | Health checking, replica failover within the shard |
| **Config Manager** | Dynamic configuration loading, hot-reload, validation |
| **Peer Discovery** | (Optional) Discover and communicate with peer proxy instances for cross-shard awareness |

---

## 4. ClickHouse Native TCP Protocol

### 4.1 Protocol Basics

The native protocol (default port 9000) is a **stateful, binary, bidirectional streaming protocol**. Unlike HTTP, both client and server can send data blocks interleaved with progress/profile info.

Key characteristics:

- **Encoding**: VarUInt for lengths, little-endian for fixed-width integers, length-prefixed strings
- **Compression**: Per-column LZ4 or ZSTD (negotiated during handshake)
- **Blocks**: Data is transferred in columnar blocks (`Block = [column_count, row_count, [Column...]]`)
- **Stateful**: Connection maintains session state (settings, temp tables, query context)

### 4.2 Handshake Flow

```
Client                                          Server
  │                                               │
  │──── ClientHello ─────────────────────────────►│
  │     (client_name, version_major/minor/patch,  │
  │      database, user, password)                │
  │                                               │
  │◄──── ServerHello ─────────────────────────────│
  │     (server_name, version_major/minor/patch,  │
  │      revision, timezone, display_name)        │
  │                                               │
  │──── Query ───────────────────────────────────►│
  │     (query_id, settings, query_text, ...)     │
  │                                               │
  │◄──── Data (Block) ───────────────────────────│
  │◄──── Progress ───────────────────────────────│
  │◄──── Data (Block) ───────────────────────────│
  │◄──── ProfileInfo ────────────────────────────│
  │◄──── EndOfStream ────────────────────────────│
```

### 4.3 Key Packet Types

**Client → Server:**

| Type ID | Name | Description |
|---|---|---|
| 0 | Hello | Initial handshake with credentials |
| 1 | Query | SQL query with settings and client info |
| 2 | Data | Data block (for INSERT) |
| 3 | Cancel | Cancel running query |
| 4 | Ping | Keepalive ping |

**Server → Client:**

| Type ID | Name | Description |
|---|---|---|
| 0 | Hello | Server info response |
| 1 | Data | Result data block |
| 2 | Exception | Error with code, message, stack trace |
| 3 | Progress | Query execution progress |
| 4 | Pong | Ping response |
| 5 | EndOfStream | Query completed |
| 6 | ProfileInfo | Query profile statistics |
| 7 | Totals | Totals row (for GROUP BY WITH TOTALS) |
| 8 | Extremes | Min/max values |
| 9 | Log | Server log entries |

### 4.4 Proxy Strategy

The proxy operates in **pass-through mode** by default:

1. **Intercept handshake**: Parse ClientHello for auth info, respond with our own ServerHello
2. **Establish backend**: Open (or reuse from pool) a connection to the target shard
3. **Forward handshake**: Send ClientHello to backend with mapped credentials
4. **Stream relay**: For each query, run through plugin chain, then bidirectionally relay packets
5. **Selective parsing**: Only fully parse packets when needed (e.g., Query packets for SQL rewriting)

For packets we don't need to inspect (Data blocks, Progress, etc.), we use **zero-copy forwarding** — read the packet header to determine type and length, then splice the bytes directly.

---

## 5. Shard & Replica Management

Since each proxy instance is bound to a single shard, cluster management is scoped to **managing replicas within that shard** — not cross-shard routing.

### 5.1 Shard-Local Topology Model

```go
// Each proxy instance manages one shard with its replicas
type ShardConfig struct {
    Name     string
    Replicas []ReplicaConfig
    Settings map[string]string  // default query settings for this shard
}

type ReplicaConfig struct {
    Host     string
    Port     int
    Weight   int               // for weighted routing among replicas
    IsBackup bool              // standby replica
}

// Optional: peer proxy awareness for cross-shard scenarios
type PeerConfig struct {
    ShardName string
    ProxyAddr string           // address of peer proxy instance
}
```

### 5.2 Health Checking

Each replica is health-checked independently:

- **Active probe**: Periodic `SELECT 1` via native protocol (configurable interval, default 5s)
- **Passive detection**: Track query errors; mark unhealthy after N consecutive failures
- **Recovery**: Gradual traffic ramp-up after replica returns healthy (circuit breaker pattern)
- **Metrics export**: Per-replica health status, latency percentiles, error rates

### 5.3 Replica Routing Strategies

Within a shard, the proxy selects which replica to forward queries to:

| Strategy | Description | Use Case |
|---|---|---|
| `round-robin` | Rotate across healthy replicas | Default, general use |
| `random` | Random healthy replica | Simple load distribution |
| `least-conn` | Fewest active connections | Uneven query complexity |
| `weighted` | Route proportional to replica weight | Heterogeneous hardware |
| `sticky-session` | Same client → same replica | Temp table workflows |

### 5.4 Connection Pool

```go
type PoolConfig struct {
    MaxIdleConns    int           // per-replica idle connections
    MaxOpenConns    int           // per-replica max connections
    ConnMaxLifetime time.Duration // max connection age
    ConnMaxIdleTime time.Duration // max idle time before close
    DialTimeout     time.Duration
}
```

Backend connections are pooled per-replica within the shard. On borrow, the proxy validates the connection is still alive (lightweight check). Connections are **not shared across queries** — each query gets a dedicated backend connection for the duration of the query (due to the stateful nature of the protocol).

---

## 6. SQL Rewrite Engine

### 6.1 Design Principles

- **Abstraction over implementation**: The proxy defines a `Rewriter` interface; AST parsing lives in the backend implementation, not the proxy itself
- **Existing gRPC rewriter as primary backend**: We already have a production `RewriterService` (gRPC) that handles AST parsing, SQL rewriting, error message rewriting, and SQL formatting
- **Composable operations**: Multiple `RewriteOption`s are applied in a single call — the rewriter service chains them internally on the AST
- **Safe by default**: If rewrite fails (SyntaxError / RewriteError), original query is forwarded (configurable: fail-open vs fail-close)
- **Error message reverse-mapping**: When ClickHouse returns an error referencing rewritten table names, the proxy calls `RewriteErrorMessage` to map them back to original names for the client

### 6.2 Rewriter Abstraction Layer

The proxy defines a backend-agnostic interface. The gRPC rewriter service is the primary implementation, but the interface allows for future local/embedded implementations or testing mocks.

```go
// RewriteResult holds the output of a rewrite operation.
type RewriteResult struct {
    SQL                    string   // rewritten SQL
    OriginalAccessedTables []string // tables referenced in original SQL (for ACL, audit)
}

// Rewriter is the abstraction the proxy uses for all SQL transformation.
// The proxy does NOT do AST parsing itself — it delegates to the backend.
type Rewriter interface {
    // Rewrite applies a sequence of rewrite operations to a SQL string.
    // Operations are applied in order on the AST inside the backend.
    Rewrite(ctx context.Context, sql string, opts []RewriteOption) (*RewriteResult, error)

    // RewriteErrorMessage reverse-maps error messages so that rewritten
    // table/database names are translated back to original names.
    // This is critical for client UX — errors should reference the names
    // the client used, not the internal rewritten names.
    RewriteErrorMessage(ctx context.Context, sql string, errMsg string, opts []RewriteOption) (string, error)

    // Format pretty-prints a SQL string (optional, used for audit/logging).
    Format(ctx context.Context, sql string) (string, error)
}
```

### 6.3 Rewrite Operations

Operations map 1:1 to the existing `RewriteOp` proto enum. The proxy constructs these from its configuration and passes them to the `Rewriter`.

```go
type RewriteOpType int

const (
    OpTableNameRewrite      RewriteOpType = iota // Rewrite table/database references
    OpLimitRewrite                               // Inject or cap LIMIT
    OpOffsetRewrite                              // Inject OFFSET
    OpSettingsRewrite                            // Inject/merge SETTINGS clause
    OpCommonTableExprRewrite                     // Inject CTE definitions
)

// RewriteOption is a single rewrite operation with its arguments.
type RewriteOption struct {
    Op   RewriteOpType
    Args interface{} // one of: TableNameArgs, LimitArgs, OffsetArgs, SettingsArgs, CTEArgs
}
```

**Operation details (aligned with existing proto):**

| Op | Args struct | Description |
|---|---|---|
| `TableNameRewrite` | `TableNameArgs` | Three mapping modes: simple `table_map`, `remote_table_map` (with addr/db/user/pwd — ideal for shard routing), `table_with_database_map` |
| `LimitRewrite` | `LimitArgs` | `ReplaceLimit` (cap if > threshold) or `ForceLimit` (unconditional override) |
| `OffsetRewrite` | `OffsetArgs` | Inject OFFSET value |
| `SettingsRewrite` | `SettingsArgs` | Typed settings (String/Bool/Int/Uint64), merged with existing SETTINGS clause |
| `CommonTableExprRewrite` | `CTEArgs` | Inject CTE definitions by alias, merged into WITH clause |

```go
// TableNameArgs — the most powerful operation, supporting 3 mapping modes.
type TableNameArgs struct {
    // Simple: "old_table" → "new_table"
    TableMap map[string]string

    // Remote: "local_table" → remote(addr, db, table, user, password)
    // This is key for shard routing — rewrite a table reference to point
    // to a specific ClickHouse node with credentials.
    RemoteTableMap map[string]RemoteTable

    // With database: "table" → (database, table)
    TableWithDatabaseMap map[string]TableWithDatabase
}

type RemoteTable struct {
    Addr     string // ClickHouse address (host:port)
    Database string
    Table    string
    User     string
    Password string
}

type LimitArgs struct {
    // Option 1: conditional — only replace if original limit is 0 or > threshold
    ReplaceLimit *ReplaceLimit
    // Option 2: unconditional — force this limit regardless
    ForceLimit *int32
}

type ReplaceLimit struct {
    Threshold int32
    ReplaceTo int32
}

type SettingsArgs struct {
    Settings []Setting
}

type Setting struct {
    Key   string
    Type  SettingType // String | Bool | Int | Uint64
    Value interface{}
}

type CTEArgs struct {
    CTEMap map[string]CTE // name → {alias, sql}
}
```

### 6.4 gRPC Backend Implementation

```go
// GRPCRewriter implements Rewriter by calling the existing RewriterService.
type GRPCRewriter struct {
    client rewriter.RewriterServiceClient
    pool   *grpc.ClientConn // connection pool to rewriter service
}

func (r *GRPCRewriter) Rewrite(ctx context.Context, sql string, opts []RewriteOption) (*RewriteResult, error) {
    // 1. Convert proxy RewriteOption → proto RewriteOption
    req := toProtoRequest(sql, opts)

    // 2. Call gRPC
    resp, err := r.client.Rewrite(ctx, req)
    if err != nil {
        return nil, fmt.Errorf("rewriter grpc: %w", err)
    }

    // 3. Map response code
    switch resp.Code {
    case rewriter.RewriteCode_Success:
        return &RewriteResult{
            SQL:                    resp.SqlAfterRewrite,
            OriginalAccessedTables: resp.OriginalAccessedTableNames,
        }, nil
    case rewriter.RewriteCode_SyntaxError:
        return nil, &RewriteSyntaxError{Message: resp.Message}
    case rewriter.RewriteCode_RewriteError:
        return nil, &RewriteTransformError{Message: resp.Message}
    }
    return nil, fmt.Errorf("unknown rewrite code: %d", resp.Code)
}

func (r *GRPCRewriter) RewriteErrorMessage(ctx context.Context, sql, errMsg string, opts []RewriteOption) (string, error) {
    resp, err := r.client.RewriteErrorMessage(ctx, &rewriter.RewriteErrorMessageRequest{
        Sql:          sql,
        ErrorMessage: errMsg,
        Options:      toProtoOptions(opts),
    })
    if err != nil {
        return errMsg, nil // fail-open: return original error
    }
    return resp.ErrorAfterRewrite, nil
}
```

### 6.5 Operator Abstraction Layer

Instead of static YAML rules that directly map to `RewriteOption`, we introduce an **Operator** layer — a pluggable, programmable abstraction where each Operator has a lifecycle, can inspect schema metadata, and dynamically produces `RewriteArgs`. Multiple Operators' args are merged, then converted to `[]RewriteOption` and sent to the Rewriter in a single call.

```
Operators (policy, programmable)  →  RewriteArgs (mergeable IR)  →  Rewriter (mechanism, gRPC)
   "decide what to rewrite"           "accumulated description"       "execute AST transform"
```

#### 6.5.1 Core Interfaces

```go
// OperatorContext carries per-query state that Operators can read and enrich.
type OperatorContext struct {
    // Query info
    SQL      string
    User     string
    Database string
    QueryID  string

    // Schema awareness — operators can inspect table structure
    Schema   SchemaProvider

    // Accumulated rewrite args from all operators (merged)
    Args     RewriteArgs

    // Key-value store for inter-operator communication
    Values   map[string]interface{}
}

// Operator is a pluggable unit that inspects query context and produces RewriteArgs.
// Each Operator represents a single concern (table mapping, safety limits, CTE injection, etc.)
// Users can implement custom Operators to add domain-specific rewrite logic.
type Operator interface {
    // Name returns a unique identifier for this operator.
    Name() string

    // Priority controls execution order (lower = earlier). Operators run in order
    // because earlier operators may populate Schema or Values that later ones depend on.
    Priority() int

    // Preprocess is called once before Do(). Use for initialization, validation,
    // or fetching external data (e.g., loading schema from a catalog service).
    Preprocess(ctx *OperatorContext) error

    // Do produces RewriteArgs for this operator. The returned args will be merged
    // with args from other operators. Returns (cached=true) if the result was served
    // from cache and the caller may skip redundant work.
    Do(ctx *OperatorContext) (cached bool, err error)

    // Cleanup is called after the rewrite (success or failure) for resource release.
    Cleanup(ctx *OperatorContext) error
}
```

#### 6.5.2 RewriteArgs — Mergeable Intermediate Representation

`RewriteArgs` is the bridge between Operators and the Rewriter. Multiple Operators produce partial args; they're merged into one, then converted to `[]RewriteOption` for the gRPC call.

```go
// RewriteArgs accumulates rewrite instructions from multiple Operators.
// Designed to be merged — no single Operator needs to know about others.
type RewriteArgs interface {
    // Table mapping accessors
    GetDatabaseTables() map[string]DatabaseTableArgs
    GetRemotes() map[string]RemoteArgs

    // CTE accessors
    GetCommonTableExpressions() map[string]CommonTableExpression

    // Merge combines another RewriteArgs into this one.
    // Later values override earlier ones for the same key (last-writer-wins).
    Merge(other RewriteArgs)
}

type DatabaseTableArgs struct {
    Database string
    Table    string
}

type RemoteArgs struct {
    Addr     string
    Database string
    Table    string
    User     string
    Password string
}

type CommonTableExpression struct {
    Alias string
    SQL   string
}
```

`RewriteArgs` maps cleanly to the proto:

| RewriteArgs method | Proto field |
|---|---|
| `GetDatabaseTables()` | `RewriteTableNameArgs.table_with_database_map` |
| `GetRemotes()` | `RewriteTableNameArgs.remote_table_map` |
| `GetCommonTableExpressions()` | `RewriteCommonTableExprArgs.cte_map` |

Limit, Offset, and Settings are also part of `RewriteArgs` (omitted above for brevity) and map directly to their proto counterparts.

#### 6.5.3 SchemaProvider — Table Metadata for Operators

Operators can inspect table schema to make decisions (e.g., "only apply PREWHERE if the table has a `date` column", "map columns based on type").

```go
// SchemaProvider gives Operators access to table metadata.
type SchemaProvider interface {
    GetTableSchema(tableName string) (TableSchema, bool)
    GetAllTableSchemas() map[string]TableSchema
    AddTableSchema(tableName string, schema TableSchema)
}

type TableSchema interface {
    GetName() string
    GetColumns() map[string]ColumnSchema
    GetType() TableType          // e.g., MergeTree, Distributed, View
    GetLabels() map[string]string // custom metadata labels
}

type ColumnSchema interface {
    GetName() string
    GetType() string  // ClickHouse type: UInt64, String, DateTime, etc.
    IsBuiltIn() bool  // system column vs user column
}
```

Schema can be populated by:
- **A dedicated schema-loading Operator** (high priority, runs first) that fetches metadata from ClickHouse `system.columns` or a catalog service
- **Static config** for well-known tables
- **Other Operators** via `SchemaProvider.AddTableSchema()` — one operator's schema discovery feeds another's logic

#### 6.5.4 Operator Pipeline Execution

```go
// OperatorPipeline manages the lifecycle of all registered Operators.
type OperatorPipeline struct {
    operators []Operator      // sorted by Priority()
    rewriter  Rewriter        // gRPC backend
    schema    SchemaProvider   // shared schema state
    failOpen  bool
}

func (p *OperatorPipeline) Execute(ctx *OperatorContext) (*RewriteResult, error) {
    // 1. Run all operators in priority order
    for _, op := range p.operators {
        if err := op.Preprocess(ctx); err != nil {
            return nil, fmt.Errorf("operator %s preprocess: %w", op.Name(), err)
        }
        if _, err := op.Do(ctx); err != nil {
            return nil, fmt.Errorf("operator %s do: %w", op.Name(), err)
        }
        defer op.Cleanup(ctx)
    }

    // 2. Convert merged RewriteArgs → []RewriteOption
    opts := ctx.Args.ToRewriteOptions()
    if len(opts) == 0 {
        return &RewriteResult{SQL: ctx.SQL}, nil // no rewrite needed
    }

    // 3. Single gRPC call with all merged options
    result, err := p.rewriter.Rewrite(ctx, ctx.SQL, opts)
    if err != nil {
        if p.failOpen {
            return &RewriteResult{SQL: ctx.SQL}, nil
        }
        return nil, err
    }
    return result, nil
}
```

```
┌────────────────────────────────────────────────────────┐
│                  Operator Pipeline                      │
│                                                        │
│   ┌──────────┐  ┌──────────┐  ┌──────────┐           │
│   │ SchemaOp │─►│ TableMap │─►│ SafetyOp │─► ...     │
│   │ P=100    │  │ P=200    │  │ P=300    │           │
│   └────┬─────┘  └────┬─────┘  └────┬─────┘           │
│        │              │              │                  │
│        ▼              ▼              ▼                  │
│   ┌─────────────────────────────────────────┐          │
│   │  RewriteArgs (merged from all operators)│          │
│   └───────────────────┬─────────────────────┘          │
│                       │ .ToRewriteOptions()            │
│                       ▼                                │
│              ┌──────────────────┐                      │
│              │  []RewriteOption │                      │
│              └────────┬─────────┘                      │
└───────────────────────┼────────────────────────────────┘
                        │ single gRPC call
                        ▼
               ┌─────────────────┐
               │ RewriterService │
               │   (AST engine)  │
               └─────────────────┘
```

#### 6.5.5 Built-in Operators

| Operator | Priority | Description |
|---|---|---|
| `SchemaLoadOperator` | 100 | Loads table schema from ClickHouse `system.columns` or config, populates `SchemaProvider` for downstream operators |
| `TableMappingOperator` | 200 | Produces `DatabaseTableArgs` / `RemoteArgs` based on config + schema. Supports static mapping and dynamic shard-aware mapping |
| `SafetyLimitOperator` | 300 | Injects `ReplaceLimit` or `ForceLimit` to cap runaway queries per user/role |
| `SettingsOperator` | 400 | Injects ClickHouse `SETTINGS` per user/role (max_execution_time, max_memory_usage, etc.) |
| `CTEInjectionOperator` | 500 | Injects CTE definitions (e.g., ACL sub-queries for row-level security) |

#### 6.5.6 Custom Operator Example

Users implement the `Operator` interface for domain-specific logic:

```go
// TenantIsolationOperator dynamically builds table mappings based on
// the authenticated tenant, using schema to discover which tables need mapping.
type TenantIsolationOperator struct {
    tenantResolver TenantResolver  // looks up tenant config from auth context
}

func (op *TenantIsolationOperator) Name() string  { return "tenant_isolation" }
func (op *TenantIsolationOperator) Priority() int  { return 250 }

func (op *TenantIsolationOperator) Preprocess(ctx *OperatorContext) error {
    // Resolve tenant from authenticated user
    _, err := op.tenantResolver.Resolve(ctx.User)
    return err
}

func (op *TenantIsolationOperator) Do(ctx *OperatorContext) (bool, error) {
    tenant, _ := op.tenantResolver.Resolve(ctx.User)

    // Use schema to find all tables that have a tenant_id column
    for name, table := range ctx.Schema.GetAllTableSchemas() {
        if _, hasTenantCol := table.GetColumns()["tenant_id"]; !hasTenantCol {
            continue
        }
        // Map each table to the tenant-specific database
        ctx.Args.GetDatabaseTables()[name] = DatabaseTableArgs{
            Database: fmt.Sprintf("tenant_%s", tenant.ID),
            Table:    name,
        }
    }
    return false, nil
}

func (op *TenantIsolationOperator) Cleanup(ctx *OperatorContext) error { return nil }
```

### 6.6 Integration with Plugin Chain

The `OperatorPipeline` is wrapped as a `QueryPlugin` so it participates in the middleware chain:

```go
type RewritePlugin struct {
    pipeline *OperatorPipeline
    rewriter Rewriter
}

func (p *RewritePlugin) OnQuery(ctx *QueryContext) (*QueryContext, error) {
    opCtx := &OperatorContext{
        SQL:      ctx.OriginalSQL,
        User:     ctx.User,
        Database: ctx.Database,
        QueryID:  ctx.QueryID,
        Schema:   p.pipeline.schema,
        Args:     NewRewriteArgs(),
        Values:   make(map[string]interface{}),
    }

    result, err := p.pipeline.Execute(opCtx)
    if err != nil {
        return nil, err
    }

    ctx.RewrittenSQL = result.SQL
    ctx.OriginalAccessedTables = result.OriginalAccessedTables
    ctx.RewriteArgs = opCtx.Args // stash for error message rewriting
    return ctx, nil
}

func (p *RewritePlugin) OnError(ctx *QueryContext, exc *Exception) error {
    if ctx.RewriteArgs == nil {
        return nil
    }
    opts := ctx.RewriteArgs.ToRewriteOptions()
    rewritten, _ := p.rewriter.RewriteErrorMessage(
        ctx, ctx.OriginalSQL, exc.Message, opts,
    )
    exc.Message = rewritten
    return nil
}
```

### 6.7 Rewrite Configuration

```yaml
rewrite:
  # gRPC rewriter backend
  backend: "grpc"
  grpc:
    addr: "rewriter.internal:9090"
    timeout: 100ms
    max_retries: 1
    pool_size: 10

  fail_open: true

  # Operator pipeline — each entry is an operator with its config
  operators:
    - name: "schema_load"
      enabled: true
      priority: 100
      config:
        source: "clickhouse"  # clickhouse | static | catalog
        cache_ttl: 60s

    - name: "table_mapping"
      enabled: true
      priority: 200
      config:
        static_map:
          "events": { database: "analytics", table: "events_local" }
        remote_map:
          "user_profiles":
            addr: "ch-shard02.internal:9000"
            database: "analytics"
            table: "user_profiles_local"
            user: "internal"
            password: "${SHARD02_PASSWORD}"

    - name: "tenant_isolation"
      enabled: true
      priority: 250
      config:
        resolver: "jwt_claim"  # extract tenant from JWT token
        claim_key: "tenant_id"

    - name: "safety_limit"
      enabled: true
      priority: 300
      config:
        default:
          replace_limit: { threshold: 100000, replace_to: 10000 }
        per_user:
          "admin": { force_limit: null }  # no limit for admin

    - name: "settings"
      enabled: true
      priority: 400
      config:
        default:
          max_execution_time: { type: "int", value: 30 }
          max_memory_usage: { type: "uint64", value: 10000000000 }

    - name: "cte_injection"
      enabled: false
      priority: 500
      config:
        cte_map:
          "allowed_tenants":
            alias: "allowed_tenants"
            sql: "SELECT tenant_id FROM acl WHERE role = 'viewer'"
```

### 6.8 Architecture: Three-Layer Responsibility Split

```
┌────────────────────────────────┐
│     Operator Layer (proxy)     │   Programmable, per-query policy
│                                │
│  • Lifecycle: Preprocess/Do/   │
│    Cleanup                     │
│  • Schema-aware decisions      │
│  • Produces RewriteArgs        │
│  • User-extensible (custom     │
│    Operator implementations)   │
│  • Caching (per-operator)      │
└──────────────┬─────────────────┘
               │ Merge all Args → []RewriteOption
               ▼
┌────────────────────────────────┐
│    Rewriter Interface (proxy)  │   Thin abstraction, backend-agnostic
│                                │
│  • Rewrite(sql, opts)          │
│  • RewriteErrorMessage(...)    │
│  • Format(sql)                 │
│  • Fail-open / fail-close      │
└──────────────┬─────────────────┘
               │ gRPC call
               ▼
┌────────────────────────────────┐
│   RewriterService (external)   │   Stateless AST engine
│                                │
│  • SQL lexing & AST parsing    │
│  • AST transformation          │
│  • AST → SQL unparsing         │
│  • Error message rewriting     │
│  • Table name extraction       │
└────────────────────────────────┘
```

This three-layer separation means:
- **Operators** own the "what to rewrite" decision — programmable, schema-aware, user-extensible, composable via `Args.Merge()`
- **Rewriter interface** is a thin stable contract — isolates the proxy from the gRPC transport details
- **RewriterService** owns the "how to rewrite" mechanism — AST parsing, transformation, unparsing. Stateless and horizontally scalable
- Custom domain logic (tenant isolation, dynamic shard routing, ACL injection) lives in Operators, not in config files or the rewriter service

---

## 7. Dynamic Plugin Framework

### 7.1 Plugin Interface

```go
// Plugin is the core interface all plugins must implement.
type Plugin interface {
    // Name returns the plugin's unique identifier.
    Name() string

    // Init is called once during proxy startup.
    Init(config map[string]interface{}) error

    // Close is called during graceful shutdown.
    Close() error
}

// QueryPlugin intercepts query-level events.
type QueryPlugin interface {
    Plugin

    // OnQuery is called before a query is sent to the backend.
    // Return modified query, or error to reject.
    OnQuery(ctx *QueryContext) (*QueryContext, error)

    // OnResult is called for each result block from the backend.
    // Return modified block, or error to terminate.
    OnResult(ctx *QueryContext, block *Block) (*Block, error)

    // OnError is called when the backend returns an exception.
    OnError(ctx *QueryContext, err *Exception) error
}

// ConnectionPlugin intercepts connection-level events.
type ConnectionPlugin interface {
    Plugin

    // OnConnect is called when a new client connects.
    OnConnect(ctx *ConnContext) error

    // OnDisconnect is called when a client disconnects.
    OnDisconnect(ctx *ConnContext)
}
```

### 7.2 QueryContext

```go
type QueryContext struct {
    // Connection info
    ClientAddr  net.Addr
    User        string
    Database    string

    // Query info
    QueryID     string
    OriginalSQL string
    RewrittenSQL string
    Settings    map[string]interface{}

    // Routing info
    TargetCluster string
    TargetShard   int
    TargetReplica string

    // Plugin data store (plugins can share state)
    Values      map[string]interface{}

    // Timing
    StartTime   time.Time
}
```

### 7.3 Plugin Chain Execution

```
Client Request
    │
    ▼
┌────────────────┐
│ Auth Plugin    │──► Reject (401) if auth fails
├────────────────┤
│ Sign Plugin    │──► Verify query signature / inject signing
├────────────────┤
│ Rate Limiter   │──► Reject (429) if rate exceeded
├────────────────┤
│ Concurrency    │──► Queue or reject if concurrency limit hit
│ Control        │
├────────────────┤
│ SQL Rewriter   │──► Transform SQL per rules
├────────────────┤
│ Metrics Plugin │──► Record query start
├────────────────┤
│ Audit Plugin   │──► Log query for audit trail
└────────────────┘
    │
    ▼
  Router → Backend
    │
    ▼
  (Response flows back through chain in reverse)
```

### 7.4 Built-in Plugins (v1)

| Plugin | Description |
|---|---|
| **auth** | Client authentication: static user/password mapping, LDAP, JWT token validation |
| **sign** | Query signing — validate or inject cryptographic signatures for query provenance |
| **rate-limit** | Token bucket rate limiting per user/IP/cluster (configurable dimensions) |
| **concurrency** | Per-user and per-cluster concurrent query limits with optional queuing |
| **rewrite** | SQL rewrite engine (§6) wrapped as a plugin |
| **metrics** | Prometheus metrics: query count, latency histogram, error rate, active connections |
| **audit** | Query audit logging to file/stdout/external system |
| **access-control** | Table/database-level access control lists per user |

### 7.5 Plugin Loading

Plugins are registered at compile time (v1) with a registry pattern. Future versions may support dynamic loading via Go plugins or gRPC-based external plugins.

```go
func init() {
    plugin.Register("auth", NewAuthPlugin)
    plugin.Register("rate-limit", NewRateLimitPlugin)
    plugin.Register("concurrency", NewConcurrencyPlugin)
    // ...
}
```

Configuration determines which plugins are active and their order:

```yaml
plugins:
  - name: auth
    enabled: true
    config:
      backend: "static"  # static | ldap | jwt
      users:
        - name: "reader"
          password: "xxx"
          mapped_user: "default"
          mapped_cluster: "analytics"

  - name: rate-limit
    enabled: true
    config:
      default_qps: 100
      per_user:
        reader: 50
        writer: 200
      burst_multiplier: 2

  - name: concurrency
    enabled: true
    config:
      default_max: 20
      per_user:
        reader: 10
      queue_size: 100
      queue_timeout: 30s
```

---

## 8. Configuration Model

### 8.1 Top-Level Config

```yaml
# clickhouse-proxy.yaml
proxy:
  listen_addr: "0.0.0.0:9000"
  max_connections: 10000
  read_timeout: 300s
  write_timeout: 300s
  graceful_shutdown_timeout: 30s

  # TLS (optional)
  tls:
    enabled: false
    cert_file: "/etc/proxy/tls/cert.pem"
    key_file: "/etc/proxy/tls/key.pem"

# This proxy instance manages one shard
shard:
  name: "shard-01"
  replicas:
    - host: "ch-shard01-r1.internal"
      port: 9000
      weight: 1
    - host: "ch-shard01-r2.internal"
      port: 9000
      weight: 1

  health_check:
    interval: 5s
    timeout: 3s
    failure_threshold: 3
    recovery_threshold: 2

  pool:
    max_idle: 10
    max_open: 50
    max_lifetime: 1h
    max_idle_time: 10m

  routing:
    strategy: "round-robin"  # round-robin | random | least-conn | weighted | sticky-session

# Optional: peer proxy instances for cross-shard awareness
peers:
  - shard_name: "shard-02"
    proxy_addr: "proxy-shard02.internal:9000"
  - shard_name: "shard-03"
    proxy_addr: "proxy-shard03.internal:9000"

plugins:
  # ... (see §7.5)

rewrite_rules:
  # ... (see §6.2)

logging:
  level: "info"
  format: "json"

metrics:
  enabled: true
  listen_addr: "0.0.0.0:9090"
  path: "/metrics"
```

### 8.2 Hot Reload

Configuration supports hot-reload via:

- **SIGHUP signal**: Reload config file
- **Admin API** (optional): HTTP endpoint for config push
- **File watcher**: Auto-detect config file changes

On reload: validate new config → apply routing/plugin changes → drain old connections gracefully.

---

## 9. Data Flow: Query Lifecycle

```
1. Client TCP connect → Listener accepts
2. ClientHello parsed → Auth plugin validates credentials
3. Auth plugin maps external user → internal ClickHouse user
4. Backend connection acquired from replica pool (or new dial)
5. Proxy sends ClientHello to backend replica with mapped credentials
6. ServerHello from backend → Proxy sends ServerHello to client

--- Per Query ---
7.  Client sends Query packet
8.  Plugin chain: OnQuery() in order
    - Rate limiter checks quota
    - Concurrency controller checks/enqueues
    - Rewrite plugin: run Operator pipeline (Preprocess → Do → merge Args)
    - Merged RewriteArgs → []RewriteOption → single gRPC call to Rewriter
    - Rewriter returns rewritten SQL + original accessed tables
    - Audit logger records query (original + rewritten)
9.  Router selects target replica within this shard
10. Forward (possibly rewritten) Query to backend replica
11. Backend streams response packets (Data, Progress, ProfileInfo...)
12. Plugin chain: OnResult() for each Data block
13. Forward packets to client
14. On EndOfStream/Exception → Plugin chain: OnError() if error
15. Metrics recorded, connection returned to pool
```

---

## 10. Project Structure

```
clickhouse-proxy/
├── cmd/
│   └── proxy/
│       └── main.go              # Entry point
├── pkg/
│   ├── config/
│   │   ├── config.go            # Config model & loading
│   │   └── reload.go            # Hot-reload logic
│   ├── protocol/
│   │   ├── codec.go             # VarUInt, block encoding/decoding
│   │   ├── packet.go            # Packet types & parser
│   │   ├── handshake.go         # Hello message handling
│   │   ├── block.go             # Data block (de)serialization
│   │   └── compress.go          # LZ4/ZSTD compression
│   ├── proxy/
│   │   ├── server.go            # TCP listener & accept loop
│   │   ├── session.go           # Per-connection session state
│   │   └── relay.go             # Bidirectional packet relay
│   ├── cluster/
│   │   ├── manager.go           # Cluster topology management
│   │   ├── health.go            # Health checking
│   │   ├── pool.go              # Connection pool
│   │   └── router.go            # Routing strategy
│   ├── rewrite/
│   │   ├── rewriter.go          # Rewriter interface definition
│   │   ├── grpc.go              # GRPCRewriter implementation (calls RewriterService)
│   │   ├── args.go              # RewriteArgs interface & default impl
│   │   ├── operator.go          # Operator interface & OperatorPipeline
│   │   ├── schema.go            # SchemaProvider, TableSchema, ColumnSchema
│   │   └── plugin.go            # RewritePlugin wrapping Pipeline as QueryPlugin
│   ├── operators/
│   │   ├── schema_load.go       # SchemaLoadOperator (fetch from CH / catalog)
│   │   ├── table_mapping.go     # TableMappingOperator (static + remote mapping)
│   │   ├── safety_limit.go      # SafetyLimitOperator (cap LIMIT per user)
│   │   ├── settings.go          # SettingsOperator (inject SETTINGS)
│   │   └── cte_injection.go     # CTEInjectionOperator (inject CTEs)
│   ├── plugin/
│   │   ├── registry.go          # Plugin registration
│   │   ├── chain.go             # Plugin chain execution
│   │   └── context.go           # QueryContext, ConnContext
│   └── plugins/
│       ├── auth/                # Auth plugin
│       ├── ratelimit/           # Rate limiter
│       ├── concurrency/         # Concurrency controller
│       ├── sign/                # Query signing
│       ├── metrics/             # Prometheus metrics
│       ├── audit/               # Audit logging
│       └── accesscontrol/       # ACL plugin
├── internal/
│   └── testutil/                # Test helpers, mock CH server
├── docs/
│   └── architecture.md          # This document
├── configs/
│   └── example.yaml             # Example config
├── go.mod
├── go.sum
├── Makefile
└── README.md
```

---

## 11. Key Design Decisions

### D1: Pass-through vs Full Parse

**Decision**: Default pass-through with selective parsing.

We only fully deserialize packets we need to inspect (Hello, Query). Data blocks, Progress, and other response packets are forwarded as raw bytes. This minimizes CPU overhead and memory allocation.

**Trade-off**: We cannot inspect or modify result data in pass-through mode. Plugins that need result inspection (e.g., row-level filtering) would require opting into full parse mode per-query.

### D2: Plugin Chain vs Event Bus

**Decision**: Ordered plugin chain (middleware pattern).

Plugins execute in a deterministic, configured order. This is simpler to reason about than an event bus and gives us explicit control over execution order (auth before rate-limit before rewrite).

**Trade-off**: Less flexible than event bus for cross-cutting concerns, but much easier to debug and predict behavior.

### D3: Connection-per-Query vs Multiplexing

**Decision**: Dedicated backend connection per client query.

The ClickHouse native protocol is stateful — query settings, temp tables, and session state are per-connection. Multiplexing would require complex state management. We use connection pooling to amortize the cost of TCP setup.

**Trade-off**: Higher connection count to backends. Mitigated by pool limits and connection reuse.

### D4: SQL Rewriting Approach

**Decision**: Delegate AST parsing to an existing external gRPC RewriterService; proxy only handles policy (rule matching, option building).

We already have a production-grade `RewriterService` that handles ClickHouse SQL parsing, AST transformation, unparsing, and error message reverse-mapping. The proxy defines an abstract `Rewriter` interface and calls this service via gRPC — it never parses SQL itself.

**Trade-off**: Network hop per rewritten query (~1-5ms). Mitigated by: (1) gRPC connection pooling, (2) only calling the rewriter when rules match (pass-through queries skip the call entirely), (3) the rewriter is stateless and horizontally scalable, (4) fail-open mode forwards original SQL if the rewriter is down. The alternative — embedding a full ClickHouse SQL parser in Go — would be high implementation cost and a constant maintenance burden as ClickHouse evolves its dialect.

---

## 12. Performance Considerations

- **Zero-copy forwarding**: Use `io.Copy` / `splice` syscall for Data blocks we don't need to parse
- **Buffer pooling**: `sync.Pool` for read/write buffers to reduce GC pressure
- **Goroutine-per-connection**: Standard Go concurrency model; ~4KB stack per goroutine
- **Connection pool warming**: Pre-dial backend connections on startup
- **Compression pass-through**: Don't decompress/recompress Data blocks unless a plugin needs the data

### 12.1 Target Benchmarks

| Metric | Target |
|---|---|
| Proxy hop latency (p50) | < 0.2ms |
| Proxy hop latency (p99) | < 1ms |
| Max concurrent connections | 10,000 |
| Throughput (pass-through) | Near line-rate |
| Memory per connection | < 64KB |

---

## 13. Observability

- **Prometheus metrics**: Query count, latency histogram (by user, cluster, shard), error rate, connection pool stats, plugin execution time
- **Structured logging**: JSON logs with query_id, user, cluster, shard, duration, status
- **Health endpoint**: HTTP `/health` and `/ready` for Kubernetes probes
- **pprof**: Optional Go pprof endpoint for profiling

---

## 14. Implementation Phases

### Phase 1: Core Proxy (MVP)

- TCP listener + native protocol codec (Hello, Query, Data, Exception, EndOfStream)
- Single-shard, single-replica pass-through proxy
- Connection pooling
- Basic auth plugin (static user mapping)
- Config file loading
- Prometheus metrics skeleton

### Phase 2: Multi-Replica & Routing

- Multi-replica topology within a shard
- Health checking with circuit breaker
- Replica routing strategies (round-robin, least-conn, weighted)
- Hot-reload config
- Optional peer proxy discovery for cross-shard awareness

### Phase 3: SQL Rewrite & Plugins

- Rewriter abstraction layer + gRPC backend integration
- Rewrite rule engine (config-driven policy → RewriteOption building)
- Error message reverse-mapping via `RewriteErrorMessage`
- Full plugin framework with chain execution
- Built-in plugins: rate-limit, concurrency, sign, audit
- Access control plugin (using `OriginalAccessedTables` from rewriter)

### Phase 4: Production Hardening

- TLS support
- Graceful shutdown & drain
- Comprehensive integration tests (with real ClickHouse)
- Performance benchmarking & optimization
- Admin API

---

## 15. Open Questions

1. **Compression handling**: Should the proxy negotiate compression independently with client and backend, or force them to agree on the same algorithm?
2. **Query cancellation**: How to propagate `Cancel` packets when a query has been routed to a different backend than the client expects?
3. **Rewriter service availability**: What happens during rewriter service downtime? Fail-open is the default, but should we support a local fallback for critical rewrite rules (e.g., safety limits)?
4. **Rewriter latency budget**: The gRPC call adds ~1-5ms per rewritten query. Should we implement result caching (keyed by normalized SQL + options) in the proxy to reduce calls for repeated query patterns?
5. **Config storage**: File-based config vs etcd/consul for multi-instance (multi-shard) proxy deployments?
6. **INSERT handling**: INSERT queries with inline data need special handling in the protocol — how much should the proxy understand about INSERT data flow? The rewriter can rewrite INSERT headers but not data payloads.
7. **Per-shard proxy coordination**: How should proxy instances discover each other? Static config, DNS, consul, or K8s service discovery?

---

## Appendix A: References

- [ClickHouse Native Protocol](https://clickhouse.com/docs/en/interfaces/tcp) — Official (limited) documentation
- [ch-go](https://github.com/ClickHouse/ch-go) — Low-level Go codec for native protocol
- [clickhouse-go v2](https://github.com/ClickHouse/clickhouse-go) — Official Go driver
- [chproxy](https://github.com/ContentSquare/chproxy) — HTTP proxy for ClickHouse
- [ProxySQL ClickHouse Support](https://proxysql.com/documentation/clickhouse-configuration/) — ProxySQL docs
