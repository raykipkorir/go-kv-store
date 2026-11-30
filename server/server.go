// Package server exposes a store.Store over TCP using a simple line-based
// text protocol.
//
// Each request is one line of space-separated tokens. Responses:
//
//	+<text>      simple status (e.g. +OK, +PONG)
//	:<int>       integer
//	$<value>     a value
//	$nil         missing value
//	*<n>         followed by n lines, one per item
//	-ERR <msg>   error
//
// Commands:
//
//	PING
//	SET key value [EX seconds]
//	GET key
//	DEL key
//	EXISTS key
//	EXPIRE key seconds
//	PERSIST key
//	TTL key        -> seconds remaining, -1 no expiry, -2 missing
//	KEYS
//	LEN
//	FLUSH
//	QUIT
//
// Values are single tokens: they cannot contain whitespace or newlines.
package server

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/raykipkorir/go-kv-store/store"
)

// maxLine bounds the size of a single request line.
const maxLine = 1 << 20

// Server serves a Store over TCP.
type Server struct {
	store  *store.Store
	logger *log.Logger

	mu      sync.Mutex
	ln      net.Listener
	conns   map[net.Conn]struct{}
	closed  bool
	connsWG sync.WaitGroup
}

// New returns a Server backed by st. If logger is nil, log.Default is used.
func New(st *store.Store, logger *log.Logger) *Server {
	if logger == nil {
		logger = log.Default()
	}
	return &Server{store: st, logger: logger, conns: make(map[net.Conn]struct{})}
}

// Serve accepts connections on ln until Close is called. It returns nil
// after a clean Close.
func (s *Server) Serve(ln net.Listener) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		ln.Close()
		return nil
	}
	s.ln = ln
	s.mu.Unlock()

	for {
		conn, err := ln.Accept()
		if err != nil {
			s.mu.Lock()
			closed := s.closed
			s.mu.Unlock()
			if closed {
				return nil
			}
			return err
		}

		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			conn.Close()
			return nil
		}
		s.conns[conn] = struct{}{}
		s.connsWG.Add(1)
		s.mu.Unlock()

		go s.handle(conn)
	}
}

// Close stops accepting connections, closes open ones, and waits for their
// handlers to return.
func (s *Server) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	var err error
	if s.ln != nil {
		err = s.ln.Close()
	}
	for c := range s.conns {
		c.Close()
	}
	s.mu.Unlock()

	s.connsWG.Wait()
	return err
}

func (s *Server) handle(conn net.Conn) {
	defer func() {
		conn.Close()
		s.mu.Lock()
		delete(s.conns, conn)
		s.mu.Unlock()
		s.connsWG.Done()
	}()

	sc := bufio.NewScanner(conn)
	sc.Buffer(make([]byte, 4096), maxLine)
	w := bufio.NewWriter(conn)

	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		quit := s.execute(w, strings.Fields(line))
		if err := w.Flush(); err != nil || quit {
			return
		}
	}
	if err := sc.Err(); err != nil && !errors.Is(err, net.ErrClosed) && !errors.Is(err, io.EOF) {
		if errors.Is(err, bufio.ErrTooLong) {
			fmt.Fprint(w, "-ERR line too long\n")
			w.Flush()
			return
		}
		s.logger.Printf("conn %s: %v", conn.RemoteAddr(), err)
	}
}

// execute runs one command and writes its response. It reports whether the
// client asked to close the connection.
func (s *Server) execute(w io.Writer, args []string) (quit bool) {
	cmd := strings.ToUpper(args[0])
	args = args[1:]

	wantArgs := func(n int) bool {
		if len(args) != n {
			fmt.Fprintf(w, "-ERR wrong number of arguments for %s\n", cmd)
			return false
		}
		return true
	}

	switch cmd {
	case "PING":
		fmt.Fprint(w, "+PONG\n")

	case "SET":
		var ttl time.Duration
		switch {
		case len(args) == 2:
		case len(args) == 4 && strings.EqualFold(args[2], "EX"):
			secs, err := strconv.Atoi(args[3])
			if err != nil || secs <= 0 {
				fmt.Fprint(w, "-ERR invalid expire time\n")
				return false
			}
			ttl = time.Duration(secs) * time.Second
		default:
			fmt.Fprint(w, "-ERR usage: SET key value [EX seconds]\n")
			return false
		}
		s.store.SetWithTTL(args[0], []byte(args[1]), ttl)
		fmt.Fprint(w, "+OK\n")

	case "GET":
		if !wantArgs(1) {
			return false
		}
		if v, ok := s.store.Get(args[0]); ok {
			fmt.Fprintf(w, "$%s\n", v)
		} else {
			fmt.Fprint(w, "$nil\n")
		}

	case "DEL":
		if !wantArgs(1) {
			return false
		}
		fmt.Fprintf(w, ":%d\n", boolInt(s.store.Delete(args[0])))

	case "EXISTS":
		if !wantArgs(1) {
			return false
		}
		fmt.Fprintf(w, ":%d\n", boolInt(s.store.Exists(args[0])))

	case "EXPIRE":
		if !wantArgs(2) {
			return false
		}
		secs, err := strconv.Atoi(args[1])
		if err != nil || secs <= 0 {
			fmt.Fprint(w, "-ERR invalid expire time\n")
			return false
		}
		fmt.Fprintf(w, ":%d\n", boolInt(s.store.Expire(args[0], time.Duration(secs)*time.Second)))

	case "PERSIST":
		if !wantArgs(1) {
			return false
		}
		fmt.Fprintf(w, ":%d\n", boolInt(s.store.Expire(args[0], 0)))

	case "TTL":
		if !wantArgs(1) {
			return false
		}
		ttl, ok := s.store.TTL(args[0])
		switch {
		case !ok:
			fmt.Fprint(w, ":-2\n")
		case ttl == 0:
			fmt.Fprint(w, ":-1\n")
		default:
			// Round up so a key with 0.4s left reports 1, not 0.
			fmt.Fprintf(w, ":%d\n", int64((ttl+time.Second-1)/time.Second))
		}

	case "KEYS":
		if !wantArgs(0) {
			return false
		}
		keys := s.store.Keys()
		fmt.Fprintf(w, "*%d\n", len(keys))
		for _, k := range keys {
			fmt.Fprintf(w, "%s\n", k)
		}

	case "LEN":
		if !wantArgs(0) {
			return false
		}
		fmt.Fprintf(w, ":%d\n", s.store.Len())

	case "FLUSH":
		if !wantArgs(0) {
			return false
		}
		s.store.Flush()
		fmt.Fprint(w, "+OK\n")

	case "QUIT":
		fmt.Fprint(w, "+BYE\n")
		return true

	default:
		fmt.Fprintf(w, "-ERR unknown command %q\n", cmd)
	}
	return false
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}
