package pxar

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fxamacker/cbor/v2"
	"github.com/pbs-plus/pbs-plus/internal/arpc"
	"github.com/pbs-plus/pbs-plus/internal/log"
	pxar "github.com/pbs-plus/pxar"
)

var clientBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 4<<20)
		return &b
	},
}

type Client struct {
	pipe       *arpc.StreamPipe
	pr         *PxarReader
	errCh      chan error
	errFwd     chan error
	errFwdDone chan struct{}
	errFwdOnce sync.Once
	closed     atomic.Bool
	name       string
}

func NewRemoteClient(pipe *arpc.StreamPipe, name string) *Client {
	c := &Client{
		pipe:       pipe,
		name:       name,
		errFwd:     make(chan error, 4096),
		errFwdDone: make(chan struct{}),
	}
	go c.forwardErrors()
	return c
}

func NewLocalClient(pr *PxarReader, name string) (*Client, chan error) {
	errCh := make(chan error, 256)
	return &Client{pr: pr, errCh: errCh, name: name}, errCh
}

// SendError forwards a restore error to the server. It is non-blocking so a
// flood of non-fatal metadata errors can never stall the worker pool.
// Remote restores hand the error to a dedicated forwarder goroutine that
// delivers each error via a synchronous RPC off the worker's critical path.
// the error is logged locally so it is never lost.
func (c *Client) SendError(ctx context.Context, err error) error {
	if c.pipe != nil {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case c.errFwd <- err:
		default:
			log.Error(err, "", "dropped", "forwarder-full", "restore", "error")

		}
		return nil
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case c.errCh <- err:
	default:
		log.Error(err, "", "dropped", "errch-full", "restore", "error")

	}
	return nil
}

func (c *Client) LookupByPath(ctx context.Context, path string) (pxar.FileInfo, error) {
	if c.pipe != nil {
		params := lookupByPathReq{Path: path}
		var info pxar.FileInfo
		if err := c.pipe.Call(ctx, "pxar.LookupByPath", &params, &info); err != nil {
			return pxar.FileInfo{}, err
		}
		return info, nil
	}

	info, err := c.pr.LookupByPath(ctx, path)
	if err != nil {
		return pxar.FileInfo{}, err
	}

	return *info, nil
}

func (c *Client) ReadDir(ctx context.Context, entryEnd uint64) ([]pxar.FileInfo, error) {
	if c.pipe != nil {
		params := readDirReq{EntryEnd: entryEnd}
		var entries []pxar.FileInfo
		if err := c.pipe.Call(ctx, "pxar.ReadDir", &params, &entries); err != nil {
			return nil, err
		}
		return entries, nil
	}

	info, err := c.pr.ReadDir(ctx, entryEnd)
	if err != nil {
		return nil, err
	}

	return info, nil
}

func (c *Client) ReadLink(ctx context.Context, entryStart, entryEnd uint64) ([]byte, error) {
	if c.pipe != nil {
		params := readLinkReq{EntryStart: entryStart, EntryEnd: entryEnd}
		var target []byte
		if err := c.pipe.Call(ctx, "pxar.ReadLink", &params, &target); err != nil {
			return nil, err
		}
		return target, nil
	}

	info, err := c.pr.ReadLink(ctx, entryStart, entryEnd)
	if err != nil {
		return nil, err
	}

	return info, nil
}

func (c *Client) ListXAttrs(ctx context.Context, entryStart, entryEnd uint64) (map[string][]byte, error) {
	if c.pipe != nil {
		params := listXAttrsReq{EntryStart: entryStart, EntryEnd: entryEnd}
		var xattrs map[string][]byte
		if err := c.pipe.Call(ctx, "pxar.ListXAttrs", &params, &xattrs); err != nil {
			return nil, err
		}
		return xattrs, nil
	}

	info, err := c.pr.ListXAttrs(ctx, entryStart, entryEnd)
	if err != nil {
		return nil, err
	}

	return info, nil
}

func (c *Client) closeErrFwd() {
	c.errFwdOnce.Do(func() {
		if c.errFwd != nil {
			close(c.errFwd)
		}
		if c.errFwdDone != nil {
			select {
			case <-c.errFwdDone:
			case <-time.After(5 * time.Second):
			}
		}
	})
}

// Fail notifies a remote restore server of a fatal restore failure before closing.
func (c *Client) Fail(err error) error {
	if c.closed.Swap(true) {
		return nil
	}
	if err == nil {
		err = errors.New("restore failed")
	}
	if c.pipe != nil {
		c.closeErrFwd()
		callErr := c.pipe.Call(context.Background(), "pxar.Fail", errorReq{Error: err.Error()}, nil)
		c.pipe.Close()
		return callErr
	}
	if c.pr != nil {
		return c.pr.Close()
	}
	return nil
}

func (c *Client) Close() error {
	if c.closed.Swap(true) {
		return nil
	}
	if c.pipe != nil {
		c.closeErrFwd()
		if err := c.pipe.Call(context.Background(), "pxar.Done", nil, nil); err != nil {
			c.pipe.Close()
			return err
		}
		c.pipe.Close()
		return nil
	}
	if c.pr != nil {
		return c.pr.Close()
	}
	return nil
}

func (c *Client) ReadFileContentReader(ctx context.Context, contentStart, contentEnd, fileSize uint64) (io.ReadCloser, error) {
	if c.pipe != nil {
		pr, pw := io.Pipe()

		streamDone := make(chan struct{})

		go func() {
			select {
			case <-ctx.Done():
				pw.CloseWithError(ctx.Err())
			case <-streamDone:
			}
		}()

		go func() {
			defer close(streamDone)
			const chunkSize = 4 << 20

			bptr := clientBufPool.Get().(*[]byte)
			buf := *bptr
			defer clientBufPool.Put(bptr)

			reqLen := chunkSize
			if int64(reqLen) > int64(fileSize) {
				reqLen = int(fileSize)
			}

			req := readContentReq{
				ContentStart: contentStart,
				ContentEnd:   contentEnd,
				FileSize:     fileSize,
				Length:       reqLen,
			}

			n, resp, err := c.pipe.CallBinaryWithMeta(ctx, "pxar.ReadContent", &req, buf)
			if err != nil {
				pw.CloseWithError(err)
				return
			}

			if n > 0 {
				if _, err := pw.Write(buf[:n]); err != nil {
					pw.CloseWithError(err)
					return
				}
			}

			offset := int64(n)

			if offset >= int64(fileSize) {
				if err := pw.Close(); err != nil {
					log.Error(err, "")
				}
				return
			}

			var handleResp handleIDResp
			if err := cbor.Unmarshal(resp.Data, &handleResp); err != nil {
				pw.CloseWithError(err)
				return
			}

			defer func() {
				closeReq := closeContentReq{HandleID: handleResp.HandleID}
				if err := c.pipe.Call(context.Background(), "pxar.CloseContent", &closeReq, nil); err != nil {
					log.Error(err, "")
				}
			}()

			readReq := readContentAtReq{HandleID: handleResp.HandleID}

			for offset < int64(fileSize) {
				reqLen := chunkSize
				if offset+int64(reqLen) > int64(fileSize) {
					reqLen = int(int64(fileSize) - offset)
				}

				readReq.Offset = offset
				readReq.Length = reqLen

				n, err := c.pipe.CallBinary(ctx, "pxar.ReadContentAt", &readReq, buf)
				if err != nil {
					pw.CloseWithError(err)
					return
				}
				if n == 0 {
					break
				}
				if _, err := pw.Write(buf[:n]); err != nil {
					pw.CloseWithError(err)
					return
				}
				offset += int64(n)
			}
			if err := pw.Close(); err != nil {
				log.Error(err, "")
			}
		}()
		return pr, nil
	}
	return c.pr.ReadFileContentReader(ctx, contentStart, contentEnd)
}

// forwardErrors drains the remote error queue, delivering each error via
// a synchronous RPC on its own goroutine. If the pipe is gone (restore
// finished or connection lost), errors are logged and draining continues
func (c *Client) forwardErrors() {
	defer close(c.errFwdDone)
	for err := range c.errFwd {
		log.Error(err, "", "restore", "error")
		if err := c.pipe.Call(context.Background(), "pxar.Error", errorReq{Error: err.Error()}, nil); err != nil {
			log.Warn("restore: error forward failed",

				"error", err.Error(), "restore", "error-forward-failed")

		}
	}
}
