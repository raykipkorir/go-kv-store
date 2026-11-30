# go-kv-store

An in-memory key-value store in Go, with a small line-based TCP server so other programs (or you, with `nc`) can talk to it. Standard library only, no dependencies.

- **Sharded and concurrency-safe:** keys are spread across 32 shards (configurable), each with its own `sync.RWMutex`, so operations on different keys rarely block each other.
- **Expiry (TTL):** keys can expire after a set time. Expired keys are removed when they're read, and a background sweeper clears the rest every second.
- **Copy in, copy out:** values are copied on `Set` and `Get`, so changing a slice you passed in or got back never changes what's stored.
- **Graceful shutdown:** on Ctrl-C or SIGTERM the server stops accepting, closes open connections and waits for handlers to finish.

## Quick start

Requires Go 1.27.1 or newer (the version set in `go.mod`).

```sh
# terminal 1
go run ./cmd/kvserver -addr :6380

# terminal 2
nc localhost 6380
SET name ray EX 30
+OK
GET name
$ray
TTL name
:30
```

Or install the binary:

```sh
go install github.com/raykipkorir/go-kv-store/cmd/kvserver@latest
kvserver -addr :6380
```

Flags:

| Flag      | Default | Meaning               |
|-----------|---------|-----------------------|
| `-addr`   | `:6380` | TCP listen address    |
| `-shards` | `32`    | Number of store shards |

## Protocol

Send one command per line, with arguments separated by spaces. Command names are case-insensitive. The first character of each reply tells you its type:

| Prefix     | Meaning                                   |
|------------|-------------------------------------------|
| `+`        | Status, e.g. `+OK`, `+PONG`               |
| `:`        | Integer                                   |
| `$`        | A value; `$nil` means the key is missing  |
| `*n`       | A list; the next `n` lines are the items  |
| `-ERR`     | Error, followed by a message              |

### Commands

| Command                  | Reply         | Description |
|--------------------------|---------------|-------------|
| `PING`                   | `+PONG`       | Health check. |
| `SET key value [EX s]`   | `+OK`         | Store a value, optionally expiring after `s` seconds. |
| `GET key`                | `$value` / `$nil` | Fetch a value. |
| `DEL key`                | `:1` / `:0`   | Delete a key; 1 if it existed. |
| `EXISTS key`             | `:1` / `:0`   | Whether the key exists. |
| `EXPIRE key s`           | `:1` / `:0`   | Set or reset a TTL on an existing key. |
| `PERSIST key`            | `:1` / `:0`   | Remove a key's TTL. |
| `TTL key`                | `:n`          | Seconds left; `-1` = no expiry, `-2` = missing. |
| `KEYS`                   | `*n` + lines  | All live keys, sorted. |
| `LEN`                    | `:n`          | Number of live keys. |
| `FLUSH`                  | `+OK`         | Delete everything. |
| `QUIT`                   | `+BYE`        | Close the connection. |

## Using the store as a library

The `store` package has no networking code, so you can import it on its own:

```sh
go get github.com/raykipkorir/go-kv-store/store
```

```go
import (
	"fmt"
	"time"

	"github.com/raykipkorir/go-kv-store/store"
)

s := store.New(
	store.WithShards(64),
	store.WithSweepInterval(500*time.Millisecond),
)
defer s.Close()

s.Set("user:42", []byte("ray"))
s.SetWithTTL("session:9f3a", []byte("active"), 30*time.Minute)

if v, ok := s.Get("user:42"); ok {
	fmt.Println(string(v)) // ray
}

ttl, _ := s.TTL("session:9f3a")
s.Expire("user:42", time.Hour)
s.Delete("user:42")
```

Options:

- `WithShards(n)`: number of shards (default 32).
- `WithSweepInterval(d)`: how often the background sweeper runs (default 1s). Use `0` to turn it off and rely only on removing expired keys when they're read.
- `WithClock(fn)`: replace the time source, for tests.

## Layout

```
store/          the key-value store: shards, locks, TTL, sweeper
server/         TCP server: accept loop, per-connection goroutines, protocol
cmd/kvserver/   the runnable binary
```

## Testing

```sh
go test -race ./...
go test -run='^$' -bench=. ./store
```

The store tests use a fake clock, so TTL tests never sleep. The server tests start a real server on a random port and run the protocol against it. On an M1 Pro, the parallel benchmark (25% writes, 1,024 keys) runs at about 100 ns/op.

## Limitations

- **No persistence.** Data lives only in memory and is lost on restart.
- **Values can't contain spaces or newlines** over TCP, because the protocol splits on whitespace. The Go API has no such limit.
- **No memory limit or eviction.** Keys accumulate until they expire or are deleted.
- **Single node.** No replication or clustering.

Possible next steps: an append-only log or snapshots for persistence, LRU eviction under a memory cap, and switching to RESP so `redis-cli` can connect.
