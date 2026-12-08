package agentfs

import (
	"bytes"
	"fmt"
	"io"
	"os"

	"github.com/fxamacker/cbor/v2"
	"github.com/pbs-plus/pbs-plus/internal/agent/agentfs/fswire"
	"github.com/pbs-plus/pbs-plus/internal/agent/allowedroots"
	"github.com/pbs-plus/pbs-plus/internal/arpc"
	"github.com/pbs-plus/pbs-plus/internal/log"
)

func (s *Server) handleStatFS(req *arpc.Request) (arpc.Response, error) {
	log.Debug("handleStatFS: encoding statFs")
	enc, err := cbor.Marshal(s.statFs)
	if err != nil {
		log.Error(err, "handleStatFS: encode failed")
		return arpc.Response{}, err
	}
	log.Debug("handleStatFS: success")
	return arpc.Response{Status: 200, Data: enc}, nil
}

func (s *Server) handleOpenFile(req *arpc.Request) (arpc.Response, error) {
	log.Debug("handleOpenFile: decoding request")
	var payload fswire.OpenFileReq
	if err := cbor.Unmarshal(req.Payload, &payload); err != nil {
		log.Error(err, "handleOpenFile: decode failed")
		return arpc.Response{}, err
	}

	if payload.Flag&(os.O_WRONLY|os.O_RDWR|os.O_APPEND|os.O_CREATE|os.O_TRUNC) != 0 {
		log.Warn("handleOpenFile: write operation blocked", "path", payload.Path)
		errBytes, err := cbor.Marshal("write operations not allowed")
		if err != nil {
			log.Error(err, "")
		}
		return arpc.Response{Status: 403, Data: errBytes}, nil
	}
	if resp, err, denied := s.deniedOutsideRoots(payload.Path); denied {
		return resp, err
	}

	path := s.abs(payload.Path)
	fh, err := s.platformOpen(path)
	if err != nil {
		return arpc.Response{}, wrapPathError("open", payload.Path, err)
	}

	handleId := s.handleIdGen.NextID()
	s.handles.Set(handleId, fh)
	dataBytes, err := cbor.Marshal(fswire.FileHandleID(handleId))
	if err != nil {
		log.Error(err, "")
		s.handles.Del(handleId)
		s.releaseHandle(fh)
		return arpc.Response{}, err
	}
	log.Debug("handleOpenFile: success",

		"is_dir", fh.isDir, "handle_id", handleId)

	return arpc.Response{Status: 200, Data: dataBytes}, nil
}

func (s *Server) handleAttr(req *arpc.Request) (arpc.Response, error) {
	log.Debug("handleAttr: decoding request")
	var payload fswire.StatReq
	if err := cbor.Unmarshal(req.Payload, &payload); err != nil {
		log.Error(err, "handleAttr: decode failed")
		return arpc.Response{}, err
	}

	if resp, err, denied := s.deniedOutsideRoots(payload.Path); denied {
		return resp, err
	}
	fullPath := s.abs(payload.Path)
	info, err := s.platformStat(fullPath)
	if err != nil {
		return arpc.Response{}, wrapPathError("stat", payload.Path, err)
	}

	data, err := cbor.Marshal(info)
	if err != nil {
		log.Error(err, "handleAttr: encode failed")
		return arpc.Response{}, err
	}
	log.Debug("handleAttr: success", "path", fullPath)
	return arpc.Response{Status: 200, Data: data}, nil
}

func (s *Server) handleXattr(req *arpc.Request) (arpc.Response, error) {
	log.Debug("handleXattr: decoding request")
	var payload fswire.StatReq
	if err := cbor.Unmarshal(req.Payload, &payload); err != nil {
		log.Error(err, "handleXattr: decode failed")
		return arpc.Response{}, err
	}

	if resp, err, denied := s.deniedOutsideRoots(payload.Path); denied {
		return resp, err
	}
	fullPath := s.abs(payload.Path)
	info, err := s.platformXstat(fullPath, payload.AclOnly)
	if err != nil {
		return arpc.Response{}, wrapPathError("xstat", payload.Path, err)
	}

	data, err := cbor.Marshal(info)
	if err != nil {
		log.Error(err, "handleXattr: encode failed")
		return arpc.Response{}, err
	}
	log.Debug("handleXattr: success", "path", fullPath)
	return arpc.Response{Status: 200, Data: data}, nil
}

// deniedOutsideRoots answers a 403 when a restriction is active and filename resolves outside every allowed root.
func (s *Server) deniedOutsideRoots(filename string) (arpc.Response, error, bool) {
	if err := allowedroots.Check(s.abs(filename)); err != nil {
		log.Warn("agentfs: path outside allowed roots", "path", filename)
		data, err := cbor.Marshal(err.Error())
		if err != nil {
			return arpc.Response{}, err, true
		}
		return arpc.Response{Status: 403, Data: data}, nil, true
	}
	return arpc.Response{}, nil, false
}

func (s *Server) handleReadDir(req *arpc.Request) (resp arpc.Response, err error) {
	log.Debug("handleReadDir: decoding request")
	var payload fswire.ReadDirReq
	if err := cbor.Unmarshal(req.Payload, &payload); err != nil {
		log.Error(err, "handleReadDir: decode failed")
		return arpc.Response{}, err
	}

	fh, exists := s.handles.Get(uint64(payload.HandleID))
	if !exists {
		log.Warn("handleReadDir: handle not found", "handle_id", payload.HandleID)
		return arpc.Response{}, os.ErrNotExist
	}

	if !fh.acquireOp() {
		log.Debug("handleReadDir: handle is closing", "handle_id", payload.HandleID)
		return arpc.Response{}, os.ErrClosed
	}
	defer func() {
		if resp.Cleanup == nil {
			fh.releaseOp()
		}
	}()

	fh.mu.Lock()
	reader := fh.dirReader
	fh.mu.Unlock()
	if reader == nil {
		return arpc.Response{}, os.ErrInvalid
	}

	encodedBatch, err := reader.NextBatch(req.Context, s.statFs.Bsize)
	if err != nil {
		return arpc.Response{}, err
	}
	log.Debug("handleReadDir: sending batch", "bytes", len(encodedBatch), "handle_id", payload.HandleID)

	return arpc.Response{
		Status:  213,
		Cleanup: fh.releaseOp,
		RawStream: func(stream arpc.ARPCStream) {
			if err := arpc.SendDataFromReader(bytes.NewReader(encodedBatch), len(encodedBatch), stream); err != nil {
				log.Error(err, "")
			}
		},
	}, nil
}

func (s *Server) handleReadAt(req *arpc.Request) (resp arpc.Response, err error) {
	log.Debug("handleReadAt: decoding request")
	var payload fswire.ReadAtReq
	if err := cbor.Unmarshal(req.Payload, &payload); err != nil {
		log.Error(err, "handleReadAt: decode failed")
		return arpc.Response{}, err
	}

	if payload.Length < 0 {
		return arpc.Response{}, fmt.Errorf("invalid length: %d", payload.Length)
	}

	fh, exists := s.handles.Get(uint64(payload.HandleID))
	if !exists {
		log.Warn("handleReadAt: handle not found", "handle_id", payload.HandleID)
		return arpc.Response{}, os.ErrNotExist
	}

	if !fh.acquireOp() {
		log.Debug("handleReadAt: handle is closing", "handle_id", payload.HandleID)
		return arpc.Response{}, os.ErrClosed
	}
	defer func() {
		if resp.Cleanup == nil {
			fh.releaseOp()
		}
	}()

	fh.mu.Lock()
	fileSize := fh.fileSize
	f := fh.file
	fh.mu.Unlock()

	if payload.Offset >= fileSize {
		return arpc.Response{Status: 213, Cleanup: fh.releaseOp, RawStream: func(stream arpc.ARPCStream) {
			if err := arpc.SendDataFromReader(bytes.NewReader(nil), 0, stream); err != nil {
				log.Error(err, "")
			}
		}}, nil
	}

	reqLen := payload.Length
	if payload.Offset+int64(reqLen) > fileSize {
		reqLen = int(fileSize - payload.Offset)
	}

	return arpc.Response{Status: 213, Cleanup: fh.releaseOp, RawStream: func(stream arpc.ARPCStream) {
		if s.readMode == "mmap" && reqLen > 0 {
			if data, cleanup, ok := s.platformMmap(fh, payload.Offset, reqLen); ok {
				defer cleanup()
				if err := arpc.SendDataFromReader(bytes.NewReader(data), len(data), stream); err != nil {
					log.Error(err, "")
				}
				return
			}
		}
		sr := io.NewSectionReader(f, payload.Offset, int64(reqLen))
		if err := arpc.SendDataFromReader(sr, reqLen, stream); err != nil {
			log.Error(err, "")
		}
	}}, nil
}

func (s *Server) handleLseek(req *arpc.Request) (arpc.Response, error) {
	log.Debug("handleLseek: decoding request")
	var payload fswire.LseekReq
	if err := cbor.Unmarshal(req.Payload, &payload); err != nil {
		log.Error(err, "handleLseek: decode failed")
		return arpc.Response{}, err
	}

	fh, exists := s.handles.Get(uint64(payload.HandleID))
	if !exists {
		log.Warn("handleLseek: handle not found", "handle_id", payload.HandleID)
		return arpc.Response{}, os.ErrNotExist
	}

	if !fh.acquireOp() {
		return arpc.Response{}, os.ErrClosed
	}
	defer fh.releaseOp()

	fh.mu.Lock()
	defer fh.mu.Unlock()

	newOffset, err := s.platformLseek(fh, payload.Offset, payload.Whence)
	if err != nil {
		log.Error(err, "handleLseek: seek failed")
		return arpc.Response{}, err
	}

	fh.logicalOffset = newOffset
	respBytes, err := cbor.Marshal(fswire.LseekResp{NewOffset: newOffset})
	if err != nil {
		log.Error(err, "")
	}
	return arpc.Response{Status: 200, Data: respBytes}, nil
}

func (s *Server) handleClose(req *arpc.Request) (arpc.Response, error) {
	log.Debug("handleClose: decoding request")
	var payload fswire.CloseReq
	if err := cbor.Unmarshal(req.Payload, &payload); err != nil {
		log.Error(err, "handleClose: decode failed")
		return arpc.Response{}, err
	}

	fh, exists := s.handles.Get(uint64(payload.HandleID))
	if !exists {
		return arpc.Response{}, os.ErrNotExist
	}

	if !fh.beginClose() {
		return arpc.Response{Status: 200}, nil
	}

	busy := !fh.waitForOps(handleCloseTimeout)
	s.handles.Del(uint64(payload.HandleID))
	if busy {
		log.Warn("handleClose: operations still in flight, deferring release", "handle_id", payload.HandleID)
		go s.releaseHandleWhenIdle(fh)
	} else {
		s.releaseHandle(fh)
	}

	data, err := cbor.Marshal("closed")
	if err != nil {
		log.Error(err, "")
	}
	return arpc.Response{Status: 200, Data: data}, nil
}

func (s *Server) releaseHandleWhenIdle(fh *FileHandle) {
	if !fh.waitForOps(forceReleaseTimeout) {
		log.Warn("agentfs: operations did not drain, forcing handle release")
	}
	s.releaseHandle(fh)
}

func (s *Server) releaseHandle(fh *FileHandle) {
	fh.mu.Lock()
	defer fh.mu.Unlock()

	if fh.released {
		return
	}
	fh.released = true

	s.platformCloseResources(fh)
	if fh.dirReader != nil {
		if err := fh.dirReader.Close(); err != nil {
			log.Error(err, "")
		}
	} else if fh.file != nil {
		if err := fh.file.Close(); err != nil {
			log.Debug("releaseHandle: file close error", "error", err)
		}
	}
}
