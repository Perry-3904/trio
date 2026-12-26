// Package natstest runs a real NATS server inside the test process.
package natstest

import (
	"net"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// FakeNatsServer is a NATS server that stops when the test ends.
type FakeNatsServer struct {
	srv  *server.Server
	dir  string
	port int
}

// NewServer starts an empty server on a free port.
func NewServer(t *testing.T) *FakeNatsServer {
	t.Helper()
	s := &FakeNatsServer{dir: t.TempDir(), port: -1} // -1 is any free port
	s.Start(t)
	s.port = s.srv.Addr().(*net.TCPAddr).Port
	return s
}

// Start starts the server again after Stop, with the same address and data.
func (s *FakeNatsServer) Start(t *testing.T) {
	t.Helper()

	srv, err := server.NewServer(&server.Options{
		Host:      "127.0.0.1",
		Port:      s.port,
		JetStream: true,
		StoreDir:  s.dir,
		NoLog:     true,
		NoSigs:    true,
	})
	if err != nil {
		t.Fatal(err)
	}

	srv.Start()
	s.srv = srv
	t.Cleanup(func() {
		srv.Shutdown()
		srv.WaitForShutdown()
	})

	if !srv.ReadyForConnections(10 * time.Second) {
		t.Fatal("NATS server did not start")
	}
}

// Stop shuts the server down and keeps its data.
func (s *FakeNatsServer) Stop() {
	s.srv.Shutdown()
	s.srv.WaitForShutdown()
}

// Connect opens a new connection, as another container would.
func (s *FakeNatsServer) Connect(t *testing.T) jetstream.JetStream {
	t.Helper()

	nc, err := nats.Connect(s.srv.ClientURL(), nats.MaxReconnects(-1), nats.ReconnectWait(100*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)

	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	return js
}

// KeyValue opens the bucket on a new connection, and creates it if needed. Its
// keys can expire.
func (s *FakeNatsServer) KeyValue(t *testing.T, name string) jetstream.KeyValue {
	t.Helper()

	kv, err := s.Connect(t).CreateOrUpdateKeyValue(t.Context(), jetstream.KeyValueConfig{
		Bucket:         name,
		LimitMarkerTTL: time.Minute, // required for keys to expire
	})
	if err != nil {
		t.Fatal(err)
	}
	return kv
}

// NewKeyValue starts a server and returns an empty bucket on it.
func NewKeyValue(t *testing.T) jetstream.KeyValue {
	t.Helper()
	return NewServer(t).KeyValue(t, "test")
}
