package web

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/fsnotify/fsnotify"
	"github.com/pbs-plus/pbs-plus/internal/log"
)

// WatchAndServe starts the HTTPS server on apiServer.Addr and reloads TLS
// certificates seamlessly if the watched files change.
func WatchAndServe(apiServer *http.Server, certFile, keyFile string, watcherFiles []string, done <-chan struct{}) {
	rawLn, err := net.Listen("tcp", apiServer.Addr)
	if err != nil {
		log.Error(err, "failed to listen HTTPS server", "addr", apiServer.Addr)
		return
	}
	tcpLn, ok := rawLn.(*net.TCPListener)
	if !ok {
		_ = rawLn.Close()
		log.Error(fmt.Errorf("unexpected listener type %T", rawLn), "failed to listen HTTPS server", "addr", apiServer.Addr)
		return
	}
	WatchAndServeListener(apiServer, tcpLn, certFile, keyFile, watcherFiles, done)
}

// WatchAndServeListener serves HTTPS over an already-bound or inherited TCP
// listener and swaps certificates atomically on disk updates without closing ln.
func WatchAndServeListener(apiServer *http.Server, ln *net.TCPListener, certFile, keyFile string, watcherFiles []string, done <-chan struct{}) {
	if ln == nil {
		return
	}

	var certPtr atomic.Pointer[tls.Certificate]
	loadCert := func() bool {
		cert, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			log.Error(err, "failed to load TLS certificate")
			return false
		}
		certPtr.Store(&cert)
		return true
	}

	for !loadCert() {
		select {
		case <-done:
			log.Info("watchAndServe: shutting down")
			return
		case <-time.After(time.Second):
		}
	}

	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		log.Error(err, "api server watcher error")
		return
	}
	defer func() {
		if err := watcher.Close(); err != nil {
			log.Error(err, "")
		}
	}()
	for _, f := range watcherFiles {
		if err := watcher.Add(f); err != nil {
			log.Error(err, "api server watcher error")
			return
		}
	}

	go func() {
		for {
			select {
			case <-done:
				return
			case event, ok := <-watcher.Events:
				if !ok {
					return
				}
				if event.Op&(fsnotify.Write|fsnotify.Create|fsnotify.Rename) != 0 {
					time.Sleep(50 * time.Millisecond)
					if loadCert() {
						log.Info("certificate file has changed, reloaded TLS certificate")
					}
				}
			case err, ok := <-watcher.Errors:
				if !ok {
					return
				}
				log.Error(err, "api server watcher error")
			}
		}
	}()

	tlsCfg := &tls.Config{
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			c := certPtr.Load()
			if c == nil {
				return nil, errors.New("tls certificate not loaded")
			}
			return c, nil
		},
		NextProtos: []string{"h2", "http/1.1"},
	}

	log.Info(fmt.Sprintf("Starting HTTPS server on %s...", ln.Addr().String()))
	tlsLn := tls.NewListener(ln, tlsCfg)
	if err := apiServer.Serve(tlsLn); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Error(err, "server failed")
	}
	log.Info("watchAndServe: shutting down")
}
