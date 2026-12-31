package jobsync

import (
	"path/filepath"

	"github.com/fxamacker/cbor/v2"
	"github.com/pbs-plus/pbs-plus/internal/agent/agentfs/fswire"
	"github.com/pbs-plus/pbs-plus/internal/agent/allowedroots"
	"github.com/pbs-plus/pbs-plus/internal/arpc"
	"github.com/pbs-plus/pbs-plus/internal/filetree"
	"github.com/pbs-plus/pbs-plus/internal/log"
)

func FileTreeHandler(req *arpc.Request, rpcSess *arpc.StreamPipe) (arpc.Response, error) {
	var reqData fswire.FileTreeReq
	err := cbor.Unmarshal(req.Payload, &reqData)
	if err != nil {
		return arpc.Response{}, err
	}
	if err := allowedroots.Refresh(); err != nil {
		log.Error(err, "filetree: allowed roots")
	}
	if err := allowedroots.Check(filepath.Join(reqData.HostPath, reqData.SubPath)); err != nil {
		log.Warn("filetree: path outside allowed roots", "path", reqData.HostPath, "subpath", reqData.SubPath)
		return arpc.Response{}, arpc.WrapError(err)
	}

	resp, err := filetree.Read(reqData.HostPath, reqData.SubPath)
	if err != nil {
		return arpc.Response{}, err
	}

	encoded, err := cbor.Marshal(resp)
	if err != nil {
		return arpc.Response{}, err
	}

	return arpc.Response{Status: 200, Data: encoded}, nil
}
