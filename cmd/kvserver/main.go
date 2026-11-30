// Command kvserver runs the in-memory KV store as a TCP server.
//
//	go run ./cmd/kvserver -addr :6380
//	nc localhost 6380
package main

import (
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/raykipkorir/go-kv-store/server"
	"github.com/raykipkorir/go-kv-store/store"
)

func main() {
	addr := flag.String("addr", ":6380", "TCP listen address")
	shards := flag.Int("shards", 32, "number of store shards")
	flag.Parse()

	st := store.New(store.WithShards(*shards))
	defer st.Close()

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatalf("listen: %v", err)
	}
	srv := server.New(st, nil)

	go func() {
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
		<-sig
		log.Print("shutting down")
		srv.Close()
	}()

	log.Printf("kvserver listening on %s", ln.Addr())
	if err := srv.Serve(ln); err != nil {
		log.Fatalf("serve: %v", err)
	}
}
