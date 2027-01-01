//go:build linux

package targetapi

import (
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"github.com/pbs-plus/pbs-plus/internal/server/web/api/respond"

	"github.com/pbs-plus/pbs-plus/internal/agent/agentfs/fswire"
	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/server/application"
	"github.com/pbs-plus/pbs-plus/internal/server/coredb"
)

func AgentLogHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			respond.MethodNotAllowed(w, r)
			return
		}

		err := log.ParseAndLogWindowsEntry(r.Body)
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		respond.JSON(w, http.StatusOK, map[string]string{"success": "true"})
	}
}

type BootstrapRequest struct {
	Hostname        string             `json:"hostname"`
	CSR             string             `json:"csr"`
	OperatingSystem string             `json:"os"`
	Drives          []fswire.DriveInfo `json:"drives"`
}

func requestClientIP(r *http.Request) string {
	clientIP := r.RemoteAddr
	if forwarded := r.Header.Get("X-FORWARDED-FOR"); forwarded != "" {
		clientIP = forwarded
	}
	return strings.Split(clientIP, ":")[0]
}

func validateAndSignAgentRequest(w http.ResponseWriter, app *application.Runtime, reqParsed BootstrapRequest) (string, string, bool) {
	if len(reqParsed.Drives) == 0 && reqParsed.OperatingSystem != "kubernetes" {
		respond.BadRequest(w, "no drives provided")
		return "", "", false
	}

	decodedCSR, err := base64.StdEncoding.DecodeString(reqParsed.CSR)
	if err != nil {
		respond.Error(w, http.StatusBadRequest, err)
		return "", "", false
	}

	cert, ca, err := app.CertManager.SignCSR(decodedCSR)
	if err != nil {
		respond.WriteErrorResponse(w, err)
		return "", "", false
	}

	return base64.StdEncoding.EncodeToString(cert), base64.StdEncoding.EncodeToString(ca), true
}

func AgentBootstrapHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			respond.MethodNotAllowed(w, r)
			return
		}

		authHeader := r.Header.Get("Authorization")
		authHeaderSplit := strings.Split(authHeader, " ")
		if len(authHeaderSplit) != 2 || authHeaderSplit[0] != "Bearer" {
			respond.Error(w, http.StatusUnauthorized, fmt.Errorf("[%s]: unauthorized bearer access: %s", r.RemoteAddr, authHeader))
			return
		}

		tokenStr := authHeaderSplit[1]
		token, err := app.Token.GetToken(tokenStr)
		if err != nil {
			respond.Error(w, http.StatusUnauthorized, fmt.Errorf("[%s]: token not found", r.RemoteAddr))
			return
		}

		if token.Revoked {
			respond.Error(w, http.StatusUnauthorized, fmt.Errorf("[%s]: token already revoked", r.RemoteAddr))
			return
		}

		var reqParsed BootstrapRequest
		err = json.NewDecoder(r.Body).Decode(&reqParsed)
		if err != nil {
			respond.Error(w, http.StatusBadRequest, err)
			return
		}

		encodedCert, encodedCA, ok := validateAndSignAgentRequest(w, app, reqParsed)
		if !ok {
			return
		}
		clientIP := requestClientIP(r)
		log.Info("bootstrapping target")
		tx, err := app.Target.NewTransaction()
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		host := coredb.AgentHost{
			Name:            reqParsed.Hostname,
			IP:              clientIP,
			Auth:            encodedCert,
			TokenUsed:       tokenStr,
			OperatingSystem: reqParsed.OperatingSystem,
		}

		_, err = app.AgentHost.GetAgentHost(reqParsed.Hostname)
		if err == nil {
			log.Info("updating host target details")
			err = app.AgentHost.UpdateAgentHost(tx, host)
			if err != nil {
				if err := tx.Rollback(); err != nil {
					log.Error(err, "")
				}
				respond.WriteErrorResponse(w, err)
				return
			}

			err = app.AgentHost.ClearAgentHostPrevAuth(tx, reqParsed.Hostname)
			if err != nil {
				if err := tx.Rollback(); err != nil {
					log.Error(err, "")
				}
				respond.WriteErrorResponse(w, err)
				return
			}
		} else {
			log.Info("creating new host target")
			err = app.AgentHost.CreateAgentHost(tx, host)
			if err != nil {
				if err := tx.Rollback(); err != nil {
					log.Error(err, "")
				}
				respond.WriteErrorResponse(w, err)
				return
			}
		}

		for _, drive := range reqParsed.Drives {
			log.Info("bootstrapping drive")

			newTarget := coredb.Target{
				Type:             coredb.TargetTypeFilesystem,
				Access:           coredb.FilesystemAccessAgent,
				AgentHost:        coredb.AgentHost{Name: reqParsed.Hostname},
				VolumeID:         drive.Letter,
				VolumeType:       drive.Type,
				VolumeFS:         drive.FileSystem,
				VolumeFreeBytes:  int(drive.FreeBytes),
				VolumeUsedBytes:  int(drive.UsedBytes),
				VolumeTotalBytes: int(drive.TotalBytes),
				VolumeFree:       drive.Free,
				VolumeUsed:       drive.Used,
				VolumeTotal:      drive.Total,
				VolumeName:       drive.VolumeName,
				Name:             coredb.GetAgentTargetName(reqParsed.Hostname, drive.Letter, reqParsed.OperatingSystem),
			}

			existingTarget, err := app.Target.GetTarget(newTarget.Name)
			if err == nil {
				newTarget.JobCount = existingTarget.JobCount
				newTarget.AgentVersion = existingTarget.AgentVersion
				newTarget.ConnectionStatus = existingTarget.ConnectionStatus

				err := app.Target.DeleteTarget(tx, newTarget.Name)
				if err != nil {
					if err := tx.Rollback(); err != nil {
						log.Error(err, "")
					}
					respond.WriteErrorResponse(w, err)
					return
				}

				err = app.Target.CreateTarget(tx, newTarget)
				if err != nil {
					if err := tx.Rollback(); err != nil {
						log.Error(err, "")
					}
					respond.WriteErrorResponse(w, err)
					return
				}
				log.Info("updated existing target auth")
			} else {
				err := app.Target.CreateTarget(tx, newTarget)
				if err != nil {
					if err := tx.Rollback(); err != nil {
						log.Error(err, "")
					}
					respond.WriteErrorResponse(w, err)
					return
				}
				log.Info("created new target")
			}
		}

		err = tx.Commit()
		if err != nil {
			if err := tx.Rollback(); err != nil {
				log.Error(err, "")
			}
			respond.WriteErrorResponse(w, err)
			return
		}

		respond.JSON(w, http.StatusOK, map[string]string{"ca": encodedCA, "cert": encodedCert})
	}
}

func selectPrevAuth(peer *x509.Certificate, auth, prevAuth string) string {
	if peer == nil || prevAuth == "" {
		return auth
	}

	prevCert, err := coredb.ParseAgentAuthCert(prevAuth)
	if err != nil || !prevCert.Equal(peer) {
		return auth
	}

	return prevAuth
}

func AgentRenewHandler(app *application.Runtime) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			respond.MethodNotAllowed(w, r)
			return
		}

		var reqParsed BootstrapRequest
		err := json.NewDecoder(r.Body).Decode(&reqParsed)
		if err != nil {
			respond.Error(w, http.StatusBadRequest, err)
			return
		}

		authHostname := r.Header.Get("X-PBS-Authenticated-Agent")
		if authHostname != "" && authHostname != reqParsed.Hostname {
			respond.Error(w, http.StatusForbidden, fmt.Errorf("hostname mismatch: authenticated as %q but request claims %q", authHostname, reqParsed.Hostname))
			return
		}

		encodedCert, encodedCA, ok := validateAndSignAgentRequest(w, app, reqParsed)
		if !ok {
			return
		}
		clientIP := requestClientIP(r)
		log.Info("renewing target certificates")

		tx, err := app.Target.NewTransaction()
		if err != nil {
			respond.WriteErrorResponse(w, err)
			return
		}

		auth, prevAuth, err := app.AgentHost.GetAgentHostAuths(reqParsed.Hostname)
		if err != nil {
			if err := tx.Rollback(); err != nil {
				log.Error(err, "")
			}
			respond.WriteErrorResponse(w, err)
			return
		}

		currentHost, err := app.AgentHost.GetAgentHost(reqParsed.Hostname)
		if err != nil {
			if err := tx.Rollback(); err != nil {
				log.Error(err, "")
			}
			respond.WriteErrorResponse(w, err)
			return
		}

		var peer *x509.Certificate
		if r.TLS != nil && len(r.TLS.PeerCertificates) > 0 {
			peer = r.TLS.PeerCertificates[0]
		}
		newPrev := selectPrevAuth(peer, auth, prevAuth)

		host := coredb.AgentHost{
			Name:            reqParsed.Hostname,
			IP:              clientIP,
			Auth:            encodedCert,
			TokenUsed:       currentHost.TokenUsed,
			OperatingSystem: reqParsed.OperatingSystem,
		}

		err = app.AgentHost.RotateAgentHostAuth(tx, host, newPrev)
		if err != nil {
			if err := tx.Rollback(); err != nil {
				log.Error(err, "")
			}
			respond.WriteErrorResponse(w, err)
			return
		}

		for _, drive := range reqParsed.Drives {
			targetName := coredb.GetAgentTargetName(reqParsed.Hostname, drive.Letter, reqParsed.OperatingSystem)

			existingTarget, err := app.Target.GetTarget(targetName)
			if err != nil {
				log.Warn("target not found during renewal, skipping")
				continue
			}

			updatedTarget := coredb.Target{
				Name:             targetName,
				Type:             coredb.TargetTypeFilesystem,
				Access:           coredb.FilesystemAccessAgent,
				AgentHost:        coredb.AgentHost{Name: reqParsed.Hostname},
				VolumeID:         drive.Letter,
				VolumeType:       drive.Type,
				VolumeFS:         drive.FileSystem,
				VolumeFreeBytes:  int(drive.FreeBytes),
				VolumeUsedBytes:  int(drive.UsedBytes),
				VolumeTotalBytes: int(drive.TotalBytes),
				VolumeFree:       drive.Free,
				VolumeUsed:       drive.Used,
				VolumeTotal:      drive.Total,
				VolumeName:       drive.VolumeName,
				JobCount:         existingTarget.JobCount,
				AgentVersion:     existingTarget.AgentVersion,
				ConnectionStatus: existingTarget.ConnectionStatus,
				MountScript:      existingTarget.MountScript,
			}

			err = app.Target.DeleteTarget(tx, targetName)
			if err != nil {
				if err := tx.Rollback(); err != nil {
					log.Error(err, "")
				}
				respond.WriteErrorResponse(w, err)
				return
			}

			err = app.Target.CreateTarget(tx, updatedTarget)
			if err != nil {
				if err := tx.Rollback(); err != nil {
					log.Error(err, "")
				}
				respond.WriteErrorResponse(w, err)
				return
			}
			log.Info("renewed target certificate")
		}

		err = tx.Commit()
		if err != nil {
			if err := tx.Rollback(); err != nil {
				log.Error(err, "")
			}
			respond.WriteErrorResponse(w, err)
			return
		}

		respond.JSON(w, http.StatusOK, map[string]string{"ca": encodedCA, "cert": encodedCert})
	}
}
