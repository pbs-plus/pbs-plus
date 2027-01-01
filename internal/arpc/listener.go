package arpc

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/xtaci/smux"
)

type deadlineListener interface {
	SetDeadline(time.Time) error
}

type tlsTCPListener struct {
	raw *net.TCPListener
	tls net.Listener
}

func (l *tlsTCPListener) Accept() (net.Conn, error)     { return l.tls.Accept() }
func (l *tlsTCPListener) Close() error                  { return l.tls.Close() }
func (l *tlsTCPListener) Addr() net.Addr                { return l.raw.Addr() }
func (l *tlsTCPListener) SetDeadline(t time.Time) error { return l.raw.SetDeadline(t) }

// ListenRaw binds a raw TCP listener whose file descriptor can later be duped
// for graceful reload handoff.
func ListenRaw(addr string) (*net.TCPListener, error) {
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("tcp listen failed: %w", err)
	}
	tcpLn, ok := ln.(*net.TCPListener)
	if !ok {
		_ = ln.Close()
		return nil, fmt.Errorf("unexpected listener type %T", ln)
	}
	return tcpLn, nil
}

// WrapTLSListener wraps a raw TCP listener with the aRPC TLS configuration while
// preserving deadline support for accept loops.
func WrapTLSListener(raw *net.TCPListener, tlsConfig *tls.Config) (net.Listener, error) {
	if raw == nil {
		return nil, errors.New("missing tcp listener")
	}
	if tlsConfig == nil {
		return nil, fmt.Errorf("missing tls config")
	}
	arpcTLS := tlsConfig.Clone()
	arpcTLS.NextProtos = []string{"pbsarpc"}
	return &tlsTCPListener{
		raw: raw,
		tls: tls.NewListener(raw, arpcTLS),
	}, nil
}

func dialServerContext(ctx context.Context, serverAddr string, tlsConfig *tls.Config) (net.Conn, error) {
	if tlsConfig == nil {
		return nil, fmt.Errorf("missing tls config")
	}

	dialer := &tls.Dialer{
		Config: tlsConfig,
	}
	conn, err := dialer.DialContext(ctx, "tcp", serverAddr)
	if err != nil {
		return nil, fmt.Errorf("TLS dial failed: %w", err)
	}

	tlsConn, ok := conn.(*tls.Conn)
	if !ok {
		if cerr := conn.Close(); cerr != nil {
			log.Debug("failed to close unexpected connection type")
		}
		return nil, fmt.Errorf("unexpected connection type: %T", conn)
	}

	state := tlsConn.ConnectionState()
	log.Info("tls: connection established", "alpn", state.NegotiatedProtocol, "tls_version", state.Version)

	return conn, nil
}

func Listen(ctx context.Context, addr string, tlsConfig *tls.Config) (net.Listener, error) {
	if tlsConfig == nil {
		return nil, fmt.Errorf("missing tls config")
	}

	arpcTLS := tlsConfig.Clone()
	arpcTLS.NextProtos = []string{"pbsarpc"}

	listener, err := tls.Listen("tcp", addr, arpcTLS)
	if err != nil {
		return nil, fmt.Errorf("tls listen failed: %w", err)
	}

	return listener, nil
}

func Serve(ctx context.Context, agentsManager *AgentsManager, listener net.Listener, router Router) error {
	var wg sync.WaitGroup
	defer wg.Wait()
	return ServeAccept(ctx, ctx, &wg, agentsManager, listener, router)
}

// ServeAccept accepts incoming TLS aRPC connections until acceptCtx is canceled
// or listener is closed, while tying established connection lifetimes to connCtx
// and tracking them on connWg. This lets a draining reload stop accepting new
// connections without tearing down active job data pipes.
func ServeAccept(acceptCtx, connCtx context.Context, connWg *sync.WaitGroup, agentsManager *AgentsManager, listener net.Listener, router Router) error {
	dlListener, hasDeadline := listener.(deadlineListener)

	for {
		select {
		case <-acceptCtx.Done():
			return acceptCtx.Err()
		default:
		}

		if hasDeadline {
			_ = dlListener.SetDeadline(time.Now().Add(2 * time.Second))
		}

		conn, err := listener.Accept()
		if err != nil {
			if hasDeadline {
				if netErr, ok := errors.AsType[net.Error](err); ok && netErr.Timeout() {
					select {
					case <-acceptCtx.Done():
						return acceptCtx.Err()
					default:
						continue
					}
				}
			}
			select {
			case <-acceptCtx.Done():
				return acceptCtx.Err()
			default:
				return err
			}
		}

		if connWg != nil {
			connWg.Add(1)
		}
		go func(c net.Conn) {
			if connWg != nil {
				defer connWg.Done()
			}
			defer func() { _ = c.Close() }()

			tlsConn, ok := c.(*tls.Conn)
			if !ok {
				return
			}

			if err := tlsConn.HandshakeContext(connCtx); err != nil {
				return
			}

			smuxS, err := smux.Server(c, defaultConfig())
			if err != nil {
				return
			}
			defer func() { _ = smuxS.Close() }()

			var reqHeaders http.Header
			stream, err := smuxS.AcceptStream()
			if err == nil {
				hdrs, rerr := readHeadersFrame(stream)
				if rerr != nil {
					log.Debug("failed to read headers, sending rejection")
					if rerr := writeRejectionFrame(stream, RejectionFrame{
						Message: "failed to parse headers",
						Code:    400,
					}); rerr != nil {
						log.Debug("failed to write rejection frame")
					}
					_ = stream.Close()
					return
				}
				reqHeaders = hdrs
			} else {
				return
			}

			pCtx, pCan := context.WithCancel(connCtx)
			defer pCan()

			pipe, id, err := agentsManager.registerStreamPipe(pCtx, smuxS, c, reqHeaders)
			if err != nil {
				log.Debug("registration failed, sending rejection", "error", err.Error())

				if rerr := writeRejectionFrame(stream, RejectionFrame{
					Message: err.Error(),
					Code:    403,
				}); rerr != nil {
					log.Debug("failed to write rejection frame")
				}
				_ = stream.Close()
				return
			}

			if err := writeHeadersSuccess(stream); err != nil {
				log.Debug("failed to send success marker")
				_ = stream.Close()
				pipe.Close()
				agentsManager.unregisterStreamIfCurrent(id, pipe)
				return
			}
			_ = stream.Close()

			defer func() {
				pipe.Close()
				agentsManager.unregisterStreamIfCurrent(id, pipe)
			}()

			pipe.SetRouter(router)

			if err := pipe.Serve(); err != nil {
				log.Error(err, "arpc: pipe serve failed")
			}
		}(conn)
	}
}

func ListenAndServe(ctx context.Context, addr string, agentsManager *AgentsManager, tlsConfig *tls.Config, router Router) error {
	listener, err := Listen(ctx, addr, tlsConfig)
	if err != nil {
		return err
	}
	defer func() { _ = listener.Close() }()

	return Serve(ctx, agentsManager, listener, router)
}
