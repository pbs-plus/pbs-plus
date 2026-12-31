//go:build linux

package jobrpc

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/pbs-plus/pbs-plus/internal/agent/agentfs/fswire"
	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/backup"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
	"github.com/pbs-plus/pbs-plus/internal/server/jobs"
	"github.com/pbs-plus/pbs-plus/internal/server/mtf"
	"github.com/pbs-plus/pbs-plus/internal/server/restore"
	"github.com/pbs-plus/pbs-plus/internal/server/rpc/cleanuprpc"
	"github.com/pbs-plus/pbs-plus/internal/server/rpcserver"
)

const (
	ServiceName           = "JobRPCService"
	backupCleanupTimeout  = 30 * time.Second
	restoreCleanupTimeout = 10 * time.Second
)

type BackupQueueArgs struct {
	Job             coredb.Backup
	SkipCheck       bool
	Web             bool
	Stop            bool
	ExtraExclusions []string
}

type RestoreQueueArgs struct {
	Job       coredb.Restore
	SkipCheck bool
	Web       bool
	Stop      bool
}

type MtfJobQueueArgs struct {
	JobID string
	Web   bool
	Stop  bool
}

type QueueReply struct {
	Status      int
	Message     string
	ExecutionID string
	UPID        string
}

type Service struct {
	ctx    context.Context
	Store  *application.Runtime
	Engine *jobs.Engine
}

type queueSpec struct {
	stop          bool
	cancel        func() error
	checkBlocked  bool
	workflowKind  string
	definitionID  string
	input         any
	locks         []string
	maxAttempts   int
	retryInterval time.Duration
	prepareQueue  func() error
	logField      string
}

func (s *Service) blockedReason(kind, definitionID string) string {
	if _, err := s.Engine.ActiveExecution(s.ctx, kind, definitionID); err == nil {
		return "this job is already queued or running"
	}
	return ""
}

func (s *Service) handleQueue(spec queueSpec, reply *QueueReply) {
	if spec.stop {
		if err := spec.cancel(); err != nil {
			reply.Status = http.StatusInternalServerError
			reply.Message = err.Error()
			return
		}
		reply.Status = http.StatusOK
		return
	}

	if spec.checkBlocked {
		if reason := s.blockedReason(spec.workflowKind, spec.definitionID); reason != "" {
			reply.Status = http.StatusConflict
			reply.Message = fmt.Sprintf("%s (%s)", jobs.ErrOneInstance, reason)
			return
		}
	}

	request, err := jobs.NewWorkflowSubmit(
		spec.workflowKind,
		spec.definitionID,
		"manual",
		"",
		spec.input,
		spec.locks,
		spec.maxAttempts,
		spec.retryInterval,
	)
	if err != nil {
		reply.Status = http.StatusInternalServerError
		reply.Message = err.Error()
		return
	}
	execution, created, err := s.Engine.Submit(s.ctx, request)
	if err != nil {
		reply.Status = http.StatusInternalServerError
		reply.Message = err.Error()
		return
	}
	if created {
		if err := spec.prepareQueue(); err != nil {
			log.Error(err, "jobrpc: failed to mint queued task", spec.logField, spec.definitionID)
		}
	}
	reply.Status = http.StatusOK
	reply.ExecutionID = execution.ID
}

func (s *Service) BackupQueue(args *BackupQueueArgs, reply *QueueReply) error {
	s.handleQueue(queueSpec{
		stop:          args.Stop,
		cancel:        func() error { return backup.CancelQueued(s.ctx, s.Store, args.Job) },
		checkBlocked:  true,
		workflowKind:  jobs.WorkflowBackup,
		definitionID:  args.Job.ID,
		input:         jobs.BackupInput{SkipCheck: args.SkipCheck, Web: args.Web, ExtraExclusions: args.ExtraExclusions},
		locks:         []string{"backup:" + args.Job.ID},
		maxAttempts:   args.Job.Retry + 1,
		retryInterval: time.Duration(max(args.Job.RetryInterval, 1)) * time.Minute,
		prepareQueue:  func() error { return backup.PrepareQueue(s.ctx, s.Store, args.Job, args.Web) },
		logField:      "backupID",
	}, reply)
	return nil
}

func (s *Service) RestoreQueue(args *RestoreQueueArgs, reply *QueueReply) error {
	s.handleQueue(queueSpec{
		stop:          args.Stop,
		cancel:        func() error { return restore.CancelQueued(s.ctx, s.Store, args.Job) },
		checkBlocked:  true,
		workflowKind:  jobs.WorkflowRestore,
		definitionID:  args.Job.ID,
		input:         jobs.RestoreInput{SkipCheck: args.SkipCheck, Web: args.Web},
		locks:         []string{"restore:" + args.Job.ID},
		maxAttempts:   args.Job.Retry + 1,
		retryInterval: time.Duration(max(args.Job.RetryInterval, 1)) * time.Minute,
		prepareQueue:  func() error { return restore.PrepareQueue(s.ctx, s.Store, args.Job, args.Web) },
		logField:      "restoreID",
	}, reply)
	return nil
}

func (s *Service) MtfQueue(args *MtfJobQueueArgs, reply *QueueReply) error {
	s.handleQueue(queueSpec{
		stop:          args.Stop,
		cancel:        func() error { return mtf.CancelQueued(s.ctx, s.Store, args.JobID) },
		workflowKind:  jobs.WorkflowMtfMigration,
		definitionID:  args.JobID,
		input:         struct{}{},
		locks:         []string{"mtf:" + args.JobID, "mtf-tape"},
		maxAttempts:   1,
		retryInterval: time.Minute,
		prepareQueue:  func() error { return mtf.PrepareQueue(s.ctx, s.Store, args.JobID, args.Web) },
		logField:      "mtfJobID",
	}, reply)
	return nil
}

func (s *Service) agentCleanup(hostname, method string, timeout time.Duration, payload any, reply *cleanuprpc.Reply) error {
	if s.Store == nil || s.Store.Agents == nil {
		reply.Status = http.StatusServiceUnavailable
		reply.Message = "agent manager unavailable"
		return nil
	}
	callCtx, cancel := context.WithTimeout(s.ctx, timeout)
	defer cancel()

	var err error
	if qSess, ok := s.Store.Agents.GetQuicPipe(hostname); ok {
		_, err = qSess.CallMessage(callCtx, method, payload)
	} else if tSess, ok := s.Store.Agents.GetStreamPipe(hostname); ok {
		_, err = tSess.CallMessage(callCtx, method, payload)
	} else {
		reply.Status = http.StatusNotFound
		reply.Message = fmt.Sprintf("agent %q not connected", hostname)
		return nil
	}
	if err != nil {
		reply.Status = http.StatusInternalServerError
		reply.Message = err.Error()
		return nil
	}
	reply.Status = http.StatusOK
	return nil
}

func (s *Service) AgentCleanupBackup(args *cleanuprpc.BackupArgs, reply *cleanuprpc.Reply) error {
	req := &fswire.BackupReq{Drive: args.Drive, BackupID: args.BackupID}
	return s.agentCleanup(args.TargetHostname, "cleanup", backupCleanupTimeout, req, reply)
}

func (s *Service) AgentCleanupRestore(args *cleanuprpc.RestoreArgs, reply *cleanuprpc.Reply) error {
	return s.agentCleanup(args.TargetHostname, "cleanup_restore", restoreCleanupTimeout, &args.Req, reply)
}

func RunServer(ctx context.Context, socketPath string, engine *jobs.Engine, app *application.Runtime) error {
	return rpcserver.Run(ctx, socketPath, ServiceName, &Service{
		ctx:    ctx,
		Store:  app,
		Engine: engine,
	})
}
