package server

import (
	"bufio"
	"fmt"
	"io"
	"log"
	"net"
	"strings"
	"testing"

	"github.com/raykipkorir/go-kv-store/store"
)

func startServer(t *testing.T) string {
	t.Helper()
	st := store.New()
	srv := New(st, log.New(io.Discard, "", 0))
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ln) }()
	t.Cleanup(func() {
		srv.Close()
		if err := <-done; err != nil {
			t.Errorf("Serve returned %v", err)
		}
		st.Close()
	})
	return ln.Addr().String()
}

type client struct {
	conn net.Conn
	r    *bufio.Reader
}

func dial(t *testing.T, addr string) *client {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return &client{conn: c, r: bufio.NewReader(c)}
}

func (c *client) do(t *testing.T, cmd string) string {
	t.Helper()
	if _, err := fmt.Fprintf(c.conn, "%s\n", cmd); err != nil {
		t.Fatal(err)
	}
	line, err := c.r.ReadString('\n')
	if err != nil {
		t.Fatalf("%s: %v", cmd, err)
	}
	return strings.TrimSuffix(line, "\n")
}

func TestProtocol(t *testing.T) {
	c := dial(t, startServer(t))

	steps := []struct{ cmd, want string }{
		{"PING", "+PONG"},
		{"GET a", "$nil"},
		{"SET a 1", "+OK"},
		{"get a", "$1"},
		{"EXISTS a", ":1"},
		{"TTL a", ":-1"},
		{"EXPIRE a 100", ":1"},
		{"TTL a", ":100"},
		{"PERSIST a", ":1"},
		{"TTL a", ":-1"},
		{"SET b 2 EX 60", "+OK"},
		{"TTL b", ":60"},
		{"LEN", ":2"},
		{"DEL a", ":1"},
		{"DEL a", ":0"},
		{"TTL a", ":-2"},
		{"SET x", "-ERR usage: SET key value [EX seconds]"},
		{"SET x y EX 0", "-ERR invalid expire time"},
		{"GET", "-ERR wrong number of arguments for GET"},
		{"NOPE", `-ERR unknown command "NOPE"`},
		{"FLUSH", "+OK"},
		{"LEN", ":0"},
	}
	for _, s := range steps {
		if got := c.do(t, s.cmd); got != s.want {
			t.Errorf("%s: got %q, want %q", s.cmd, got, s.want)
		}
	}
}

func TestKeys(t *testing.T) {
	c := dial(t, startServer(t))
	c.do(t, "SET b 1")
	c.do(t, "SET a 1")
	if got := c.do(t, "KEYS"); got != "*2" {
		t.Fatalf("KEYS header = %q", got)
	}
	for _, want := range []string{"a", "b"} {
		line, _ := c.r.ReadString('\n')
		if got := strings.TrimSpace(line); got != want {
			t.Fatalf("KEYS item = %q, want %q", got, want)
		}
	}
}

func TestQuit(t *testing.T) {
	c := dial(t, startServer(t))
	if got := c.do(t, "QUIT"); got != "+BYE" {
		t.Fatalf("QUIT = %q", got)
	}
	if _, err := c.r.ReadByte(); err != io.EOF {
		t.Fatalf("expected EOF after QUIT, got %v", err)
	}
}

func TestSharedStateAcrossClients(t *testing.T) {
	addr := startServer(t)
	a, b := dial(t, addr), dial(t, addr)
	a.do(t, "SET shared hello")
	if got := b.do(t, "GET shared"); got != "$hello" {
		t.Fatalf("got %q", got)
	}
}
