package arpc

import (
	"context"
	"crypto/x509"
	"testing"
	"time"
)

func TestShutdownQuicServerClosesAgentSessionBeforeTransportClose(t *testing.T) {
	if testing.Short() {
		t.Skip("binds UDP sockets")
	}

	serverTLS := newQuicServerTLS(t)

	transport, err := newTestQuicTransport("127.0.0.1:0", nil)
	if err != nil {
		t.Fatalf("quic transport: %v", err)
	}

	listener, err := ListenQuic(transport, serverTLS)
	if err != nil {
		_ = CloseQuicTransport(transport)
		t.Fatalf("quic listen: %v", err)
	}

	agentsManager := NewAgentsManager()
	agentsManager.SetExtraExpectFunc(func(string, []*x509.Certificate) bool { return true })

	serveCtx, cancelServe := context.WithCancel(t.Context())
	served := make(chan struct{})
	serveErr := make(chan error, 1)
	go func() {
		defer close(served)
		serveErr <- ServeQuic(serveCtx, agentsManager, listener, NewRouter())
	}()

	client, err := DialQuic(t.Context(), listener.Addr().String(), newTestClientTLS(t), nil)
	if err != nil {
		cancelServe()
		t.Fatalf("dial: %v", err)
	}
	defer client.Close()

	clientServeErr := make(chan error, 1)
	go func() { clientServeErr <- client.Serve() }()

	waitUntil(t, 2*time.Second, func() bool { return agentsManager.IsOnline("client") }, "session never registered")

	shutdownDone := make(chan struct{})
	go func() {
		defer close(shutdownDone)
		ShutdownQuicServer(cancelServe, listener, transport, nil, served, 10*time.Second)
	}()

	select {
	case err := <-clientServeErr:
		if err == nil {
			t.Fatal("agent Serve returned nil; expected the server's connection close")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("agent never observed the server closing its session within 3s; " +
			"the transport was torn down before CONNECTION_CLOSE was sent")
	}

	select {
	case <-shutdownDone:
	case <-time.After(5 * time.Second):
		t.Fatal("ShutdownQuicServer did not return")
	}

	select {
	case <-served:
	default:
		t.Fatal("server ServeQuic still running after ShutdownQuicServer returned")
	}

	if agentsManager.IsOnline("client") {
		t.Fatal("server still reports the agent online after shutdown")
	}
}

func TestShutdownQuicServerWithoutRunningEndpoint(t *testing.T) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		ShutdownQuicServer(nil, nil, nil, nil, nil, time.Second)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("ShutdownQuicServer blocked with nothing to stop")
	}
}

func TestShutdownQuicServerUsesFallbackConnWithoutTransport(t *testing.T) {
	transport, err := newTestQuicTransport("127.0.0.1:0", nil)
	if err != nil {
		t.Fatalf("quic transport: %v", err)
	}
	conn := transport.Conn
	addr := conn.LocalAddr()

	served := make(chan struct{})
	close(served)

	done := make(chan struct{})
	go func() {
		defer close(done)
		ShutdownQuicServer(nil, nil, nil, conn, served, time.Second)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("ShutdownQuicServer blocked on an already-served channel")
	}

	if _, err := conn.WriteTo([]byte("x"), addr); err == nil {
		t.Fatal("fallback packet conn still writable after shutdown")
	}
}
