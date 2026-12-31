package arpc

import (
	"context"
	"fmt"
	"net/http"

	"github.com/fxamacker/cbor/v2"
	"github.com/pbs-plus/pbs-plus/internal/log"
)

type Request struct {
	Context context.Context     `cbor:"-"`
	Method  string              `cbor:"method"`
	Payload []byte              `cbor:"payload"`
	Headers map[string][]string `cbor:"headers,omitempty"`
}

type Response struct {
	Status    int              `cbor:"status"`
	Message   string           `cbor:"message"`
	Data      []byte           `cbor:"data"`
	RawStream func(ARPCStream) `cbor:"-"`
	Cleanup   func()           `cbor:"-"`
}

type SerializableError struct {
	ErrorType     string `cbor:"error_type"`
	Message       string `cbor:"message"`
	Op            string `cbor:"op"`
	Path          string `cbor:"path"`
	OriginalError error  `cbor:"-"`
}

type RawStreamHandler func(ARPCStream) error

var readySignal = []byte{0xFF}

const StatusRawStream = 213

type streamOpener interface {
	openRPCStream(ctx context.Context) (ARPCStream, error)
}

type rpcCaller struct {
	enc    cbor.EncMode
	dec    cbor.DecMode
	opener streamOpener
}

func (c rpcCaller) checkRPCError(resp *Response) error {
	if resp.Status != http.StatusOK {
		if len(resp.Data) > 0 {
			var serErr SerializableError
			if err := c.dec.Unmarshal(resp.Data, &serErr); err == nil {
				return UnwrapError(serErr)
			}
		}
		return fmt.Errorf("RPC error: %s (status %d)", resp.Message, resp.Status)
	}
	return nil
}

func performHandshake(stream ARPCStream) error {
	if _, err := stream.Write(readySignal); err != nil {
		return fmt.Errorf("write ready signal: %w", err)
	}

	var ack [1]byte
	if _, err := stream.Read(ack[:]); err != nil {
		return fmt.Errorf("read ack signal: %w", err)
	}
	if ack[0] != 0xAA {
		return fmt.Errorf("invalid ack signal: expected 0xAA, got 0x%02X", ack[0])
	}
	return nil
}

func (c rpcCaller) call(ctx context.Context, method string, payload any) (ARPCStream, *Response, error) {
	stream, err := c.opener.openRPCStream(ctx)
	if err != nil {
		return nil, nil, err
	}

	enc := c.enc.NewEncoder(stream)
	dec := c.dec.NewDecoder(stream)

	if deadline, ok := ctx.Deadline(); ok {
		if err := stream.SetDeadline(deadline); err != nil {
			log.Error(err, "arpc: failed to set stream deadline")
		}
	}

	var payloadBytes []byte
	if payload != nil {
		switch p := payload.(type) {
		case []byte:
			payloadBytes = p
		default:
			payloadBytes, err = c.enc.Marshal(p)
			if err != nil {
				releaseStream(stream)
				return nil, nil, fmt.Errorf("marshal payload: %w", err)
			}
		}
	}

	req := Request{Method: method, Payload: payloadBytes}
	if err := enc.Encode(req); err != nil {
		releaseStream(stream)
		return nil, nil, fmt.Errorf("write request: %w", err)
	}

	var resp Response
	if err := dec.Decode(&resp); err != nil {
		releaseStream(stream)
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		return nil, nil, fmt.Errorf("decode response: %w", err)
	}

	return stream, &resp, nil
}

func (c rpcCaller) Call(ctx context.Context, method string, payload any, out any) error {
	stream, resp, err := c.call(ctx, method, payload)
	if err != nil {
		return err
	}
	defer releaseStream(stream)

	if resp.Status == StatusRawStream {
		handler, ok := out.(RawStreamHandler)
		if !ok || handler == nil {
			return fmt.Errorf("invalid out handler while in raw stream mode")
		}

		if err := performHandshake(stream); err != nil {
			return err
		}

		return handler(stream)
	}

	if err := c.checkRPCError(resp); err != nil {
		return err
	}

	if out == nil || len(resp.Data) == 0 {
		return nil
	}
	switch dst := out.(type) {
	case *[]byte:
		*dst = append((*dst)[:0], resp.Data...)
		return nil
	default:
		return c.dec.Unmarshal(resp.Data, out)
	}
}

func (c rpcCaller) CallData(ctx context.Context, method string, payload any) ([]byte, error) {
	var out []byte
	if err := c.Call(ctx, method, payload, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (c rpcCaller) CallMessage(ctx context.Context, method string, payload any) (string, error) {
	stream, resp, err := c.call(ctx, method, payload)
	if err != nil {
		return "", err
	}
	defer releaseStream(stream)

	if resp.Status == StatusRawStream {
		return "", fmt.Errorf("RPC error: raw stream not supported by CallMessage (status %d)", StatusRawStream)
	}

	if err := c.checkRPCError(resp); err != nil {
		return "", err
	}

	return resp.Message, nil
}

func (s *StreamPipe) openRPCStream(ctx context.Context) (ARPCStream, error) {
	return s.openStream(ctx)
}

func (s *StreamPipe) caller() rpcCaller {
	return rpcCaller{
		enc:    s.cborEnc,
		dec:    s.cborDec,
		opener: s,
	}
}

func (s *StreamPipe) Call(ctx context.Context, method string, payload any, out any) error {
	return s.caller().Call(ctx, method, payload, out)
}

func (s *StreamPipe) CallData(ctx context.Context, method string, payload any) ([]byte, error) {
	return s.caller().CallData(ctx, method, payload)
}

func (s *StreamPipe) CallMessage(ctx context.Context, method string, payload any) (string, error) {
	return s.caller().CallMessage(ctx, method, payload)
}

func (s *StreamPipe) CallBinary(ctx context.Context, method string, payload any, dst []byte) (int, error) {
	n, _, err := s.CallBinaryWithMeta(ctx, method, payload, dst)
	return n, err
}

func (s *StreamPipe) CallBinaryWithMeta(ctx context.Context, method string, payload any, dst []byte) (int, *Response, error) {
	stream, resp, err := s.caller().call(ctx, method, payload)
	if err != nil {
		return 0, nil, err
	}
	defer releaseStream(stream)

	if resp.Status != StatusRawStream {
		var serErr SerializableError
		if err := s.cborDec.Unmarshal(resp.Data, &serErr); err == nil {
			return 0, resp, &RemoteError{Err: UnwrapError(serErr)}
		}
		return 0, resp, &RemoteError{Err: fmt.Errorf("RPC error: status %d", resp.Status)}
	}

	if err := performHandshake(stream); err != nil {
		return 0, resp, err
	}

	n, err := ReceiveDataInto(stream, dst)
	return n, resp, err
}
