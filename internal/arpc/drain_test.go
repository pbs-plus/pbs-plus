package arpc

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"
)

func TestServeAcceptAndCloseControlPipesPreservesDataPipes(t *testing.T) {
	ensureGlobalCAs(t)
	serverCert := serverCA.issueCert(t, "localhost", false, []net.IP{net.ParseIP("127.0.0.1")}, []string{"localhost"})
	serverTLS := &tls.Config{
		Certificates: []tls.Certificate{serverCert},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    clientCA.caPool,
		MinVersion:   tls.VersionTLS13,
	}

	rawLn, err := ListenRaw("127.0.0.1:0")
	if err != nil {
		t.Fatalf("ListenRaw: %v", err)
	}
	wrappedLn, err := WrapTLSListener(rawLn, serverTLS)
	if err != nil {
		_ = rawLn.Close()
		t.Fatalf("WrapTLSListener: %v", err)
	}

	agents := NewAgentsManager()
	agents.SetExtraExpectFunc(func(clientID string, _ []*x509.Certificate) bool {
		return true
	})

	router := NewRouter()
	router.Handle("ping", func(req *Request) (Response, error) {
		return Response{Status: http.StatusOK, Message: "pong"}, nil
	})

	acceptCtx, acceptCancel := context.WithCancel(context.Background())
	connCtx, connCancel := context.WithCancel(context.Background())
	t.Cleanup(func() {
		acceptCancel()
		connCancel()
		_ = wrappedLn.Close()
	})

	var connWg sync.WaitGroup
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- ServeAccept(acceptCtx, connCtx, &connWg, agents, wrappedLn, router)
	}()

	addr := wrappedLn.Addr().String()
	clientTLS := newTestClientTLS(t)

	// Connect primary control pipe ("client").
	ctrlPipe, err := ConnectToServer(connCtx, addr, http.Header{}, clientTLS)
	if err != nil {
		t.Fatalf("connect ctrlPipe: %v", err)
	}
	ctrlPipe.SetRouter(router)
	go func() { _ = ctrlPipe.Serve() }()
	defer ctrlPipe.Close()

	// Connect backup data pipe ("client|bkp-1").
	dataHdrs := http.Header{}
	dataHdrs.Set("X-PBS-Plus-BackupID", "bkp-1")
	dataPipe, err := ConnectToServer(connCtx, addr, dataHdrs, clientTLS)
	if err != nil {
		t.Fatalf("connect dataPipe: %v", err)
	}
	dataPipe.SetRouter(router)
	go func() { _ = dataPipe.Serve() }()
	defer dataPipe.Close()

	// Wait until both are registered in AgentsManager.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		_, ctrlOK := agents.GetStreamPipe("client")
		_, dataOK := agents.GetStreamPipe("client|bkp-1")
		if ctrlOK && dataOK {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, ok := agents.GetStreamPipe("client"); !ok {
		t.Fatal("control pipe did not register")
	}
	srvDataPipe, ok := agents.GetStreamPipe("client|bkp-1")
	if !ok {
		t.Fatal("data pipe did not register")
	}

	// Simulate reload drain: stop accepting new connections and close primary control pipes.
	acceptCancel()
	_ = wrappedLn.Close()
	select {
	case err := <-serveDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("ServeAccept error = %v, want %v", err, context.Canceled)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("ServeAccept did not stop after acceptCancel+Close")
	}

	agents.CloseControlPipes()

	// Control pipe should disconnect promptly.
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if _, ok := agents.GetStreamPipe("client"); !ok {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, ok := agents.GetStreamPipe("client"); ok {
		t.Fatal("expected control pipe to be closed by CloseControlPipes")
	}

	// Data pipe must still be registered and functional!
	if _, ok := agents.GetStreamPipe("client|bkp-1"); !ok {
		t.Fatal("expected data pipe to stay open after ServeAccept stop + CloseControlPipes")
	}
	msg, err := srvDataPipe.CallMessage(connCtx, "ping", nil)
	if err != nil {
		t.Fatalf("RPC over surviving data pipe failed: %v", err)
	}
	if msg != "pong" {
		t.Fatalf("got %q, want pong", msg)
	}

	// Closing connCtx tears down the remaining data pipe cleanly.
	connCancel()
	wgDone := make(chan struct{})
	go func() {
		connWg.Wait()
		close(wgDone)
	}()
	select {
	case <-wgDone:
	case <-time.After(3 * time.Second):
		t.Fatal("connWg did not drain after connCancel")
	}
}
