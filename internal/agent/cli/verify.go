package cli

import (
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"sync"

	"github.com/fxamacker/cbor/v2"
	"github.com/pbs-plus/pbs-plus/internal/agent/updater"
	"github.com/pbs-plus/pbs-plus/internal/agent/verification"
	"github.com/pbs-plus/pbs-plus/internal/arpc"
	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/validate"
)

var (
	verificationStarts sync.Mutex
	verificationRuns   = make(map[string]*exec.Cmd)
)

func cmdVerify(verifyID *string) {
	if *verifyID == "" {
		fmt.Fprintln(os.Stderr, "Error: verifyID is required")
		os.Exit(1)
	}

	if err := validate.ValidateJobID(*verifyID); err != nil {
		os.Exit(1)
	}

	log.L = log.WithScope(log.Scope{VerifyID: *verifyID})

	address, tlsConfig, err := loadARPCConfig(cmdModeVerify)
	if err != nil {
		log.Error(err, "verify: config load failed")
		os.Exit(1)
	}

	headers := http.Header{}
	headers.Add("X-PBS-Plus-VerifyID", *verifyID)

	ctx, cancel := signalContext(cmdModeVerify)
	defer cancel()

	var wg sync.WaitGroup

	wg.Go(func() {
		defer log.Info("verify: arpc session handler shutting down")
		log.Info("verify: attempting connection")

		session, err := arpc.ConnectToServer(ctx, address, headers, tlsConfig)
		if err != nil {
			if isForbiddenRejection(err) {
				log.Error(err, "verify: authorization failed, shutting down")
			} else {
				log.Error(err, "verify: connection failed")
			}
			cancel()
			return
		}
		defer session.Close()

		router := arpc.NewRouter()
		router.Handle("verify_chunk_file", verification.VerifyChunkFileHandler)
		session.SetRouter(router)
		log.Info("verify: session ready, serving")
		if err := session.Serve(); err != nil {
			log.Warn("verify: ARPC session ended", "error", err.Error())
		}
	})

	wg.Wait()
	log.Info("verify: finished")
}

func VerifyStartHandler(req *arpc.Request) (arpc.Response, error) {
	var reqData verification.VerifyStartReq
	if err := cbor.Unmarshal(req.Payload, &reqData); err != nil {
		return arpc.Response{}, err
	}

	key := reqData.IdempotencyKey
	if key == "" {
		key = reqData.VerifyID
	}

	verificationStarts.Lock()
	defer verificationStarts.Unlock()
	if cmd := verificationRuns[key]; cmd != nil {
		return arpc.Response{Status: 200, Message: fmt.Sprintf("%d", cmd.Process.Pid)}, nil
	}

	if err := updater.AcquireJob(); err != nil {
		return arpc.Response{}, arpc.WrapError(err)
	}
	cmd, err := ExecVerification(reqData.VerifyID)
	if err != nil {
		updater.ReleaseJob()
		return arpc.Response{}, err
	}
	verificationRuns[key] = cmd
	go func() {
		_ = cmd.Wait()
		verificationStarts.Lock()
		if verificationRuns[key] == cmd {
			delete(verificationRuns, key)
		}
		verificationStarts.Unlock()
		updater.ReleaseJob()
	}()

	return arpc.Response{Status: 200, Message: fmt.Sprintf("%d", cmd.Process.Pid)}, nil
}

func ExecVerification(verifyID string) (*exec.Cmd, error) {
	log.Info("verify: exec begin")
	if err := validate.ValidateJobID(verifyID); err != nil {
		return nil, fmt.Errorf("invalid verifyID: %w", err)
	}

	child, err := forkChild(cmdModeVerify, verifyID)
	if err != nil {
		return nil, err
	}

	startChildLogRelay(cmdModeVerify, child.stdout, child.stderr, nil)
	log.Info("verify: returning to parent", "pid", child.cmd.Process.Pid)

	return child.cmd, nil
}
