// Copyright 2024-2026 Sekops Sarl
// Author: Bernard Gutermann <bernard.gutermann@sekops.ch>
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package kvfs

// The terminal-error contract of a TUS commit: every FinishUpload failure discards the session
// and its staged bytes, because nothing re-runs the commit (tusd answers a PATCH at the size
// without the store, and the resume HEAD would read the staged size as complete). A discard that
// fails is loud: counted, logged as kept and never reported as a discard.

import (
	"context"
	stderrors "errors"
	"net/http"

	tusd "github.com/tus/tusd/v2/pkg/handler"
)

// Commit failure classes: the label set of kvfs_tus_commit_failures_total and the rows of the
// status table that answer 500 or 507.
const (
	classBlobUpload   = "blob_upload"
	classStaging      = "staging"
	classLegacy       = "legacy"
	classCASExhausted = "cas_exhausted"
	classQuota        = "quota"
	classStore        = "store"
	classSnapshot     = "snapshot"
	classOther        = "other"
)

var commitFailureClasses = []string{classBlobUpload, classStaging, classLegacy, classCASExhausted, classQuota, classStore, classSnapshot, classOther}

// The refusal classes of the discard-failure counter: a client-caused refusal whose discard failed.
const (
	refusalLocked       = "locked"
	refusalPrecondition = "precondition"
	refusalNotFound     = "not_found"
	refusalPermission   = "permission"
)

var discardRefusalClasses = []string{refusalLocked, refusalPrecondition, refusalNotFound, refusalPermission}

// commitError carries the class of a commit fault that has no errtypes class of its own;
// keepBlob says the head may name the session's blob, so the commit does not roll it back.
type commitError struct {
	class    string
	err      error
	keepBlob bool
}

func (e commitError) Error() string { return e.err.Error() }
func (e commitError) Unwrap() error { return e.err }

// errSnapshotFailed refuses a write that could not keep the replaced content as a version; the
// TUS contract answers it as the 500 snapshot class and discards the session.
type errSnapshotFailed struct{ cause error }

func (e errSnapshotFailed) Error() string {
	return "kvfs: failed to keep the replaced content as a version: " + e.cause.Error()
}
func (e errSnapshotFailed) Unwrap() error { return e.cause }

// commit500 is the user-facing tusd error of an infrastructure or snapshot fault: the class
// names the seat, the status tells the client the save did not land and the session is gone.
func commit500(class string) tusd.Error {
	return tusd.NewError("ERR_COMMIT_FAILED", "the upload could not be committed ("+class+")", http.StatusInternalServerError)
}

// refusalClass names a client-caused refusal for the discard-failure counter.
func refusalClass(status int) string {
	switch status {
	case http.StatusLocked:
		return refusalLocked
	case http.StatusPreconditionFailed:
		return refusalPrecondition
	case http.StatusNotFound:
		return refusalNotFound
	case http.StatusForbidden:
		return refusalPermission
	}
	return classOther
}

// isStoreFault reports an error without a class of its own: not a refusal the data handlers
// map, not a commit class, not a snapshot failure. Such an error came from the store and its
// write may have landed.
func isStoreFault(err error) bool {
	if _, ok := tusErrorFor(err); ok {
		return false
	}
	var ce commitError
	var snap errSnapshotFailed
	return !stderrors.As(err, &ce) && !stderrors.As(err, &snap)
}

// classifyCommit maps a commitNode error to its class, its tusd answer, whether it is a commit
// fault (counted in kvfs_tus_commit_failures_total) or a refusal the client caused, and whether
// the session's blob must stay: a store error's write may still land and name it, so the blob
// stays for the sweep, which reclaims it once nothing names it.
func classifyCommit(err error) (class string, te tusd.Error, commitFault, keepBlob bool) {
	var snap errSnapshotFailed
	if stderrors.As(err, &snap) {
		return classSnapshot, commit500(classSnapshot), true, false
	}
	if t, ok := tusErrorFor(err); ok {
		if t.HTTPResponse.StatusCode == http.StatusInsufficientStorage {
			return classQuota, t, true, false
		}
		return refusalClass(t.HTTPResponse.StatusCode), t, false, false
	}
	var ce commitError
	if stderrors.As(err, &ce) {
		return ce.class, commit500(ce.class), true, ce.keepBlob
	}
	return classStore, commit500(classStore), true, true
}

// terminateFailed ends a failed commit: the counter for a commit fault, the discard and one line
// per outcome. A failed discard leaves the session or its bytes in place and is the residue the
// warning, the counter and the alert exist for.
func (u *kvfsUpload) terminateFailed(ctx context.Context, class string, commitFault bool, te tusd.Error) error {
	if commitFault {
		TUSCommitFailures.WithLabelValues(class).Inc()
	}
	if termErr := u.Terminate(ctx); termErr != nil {
		TUSDiscardFailures.WithLabelValues(class).Inc()
		u.driver.log.Warn().Err(termErr).Str("session_id", u.session.ID).Str("class", class).Int("status", te.HTTPResponse.StatusCode).
			Msg("kvfs: FinishUpload failed - discard failed, session kept")
		return te
	}
	u.driver.log.Info().Str("session_id", u.session.ID).Str("class", class).Int("status", te.HTTPResponse.StatusCode).
		Msg("kvfs: FinishUpload failed - session discarded")
	return te
}
