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

import (
	stderrors "errors"
	"net/http"

	tusd "github.com/tus/tusd/v2/pkg/handler"

	"github.com/opencloud-eu/reva/v2/pkg/errtypes"
)

// tusErrorFor maps a commit refusal to the tusd error the TUS data handler answers with: the
// rows of the status table a client caused or can act on (507 quota, 423 lock, 412 precondition,
// 404 parent gone, 403 permission revoked). The class is read through wrapping, so a refusal
// keeps its status however it travelled. A fault without a row answers 500 through commit500;
// every row ends the session (terminateFailed).
func tusErrorFor(err error) (tusd.Error, bool) {
	var (
		storage  errtypes.IsInsufficientStorage
		locked   errtypes.IsLocked
		aborted  errtypes.IsAborted
		precond  errtypes.IsPreconditionFailed
		notFound errtypes.IsNotFound
		denied   errtypes.IsPermissionDenied
	)
	switch {
	case stderrors.As(err, &storage):
		return tusd.NewError("ERR_QUOTA_EXCEEDED", err.Error(), http.StatusInsufficientStorage), true
	case stderrors.As(err, &locked):
		return tusd.NewError("ERR_LOCKED", "resource is locked", http.StatusLocked), true
	case stderrors.As(err, &aborted), stderrors.As(err, &precond):
		return tusd.NewError("ERR_PRECONDITION_FAILED", err.Error(), http.StatusPreconditionFailed), true
	case stderrors.As(err, &notFound):
		return tusd.NewError("ERR_UPLOAD_TARGET_NOT_FOUND", err.Error(), http.StatusNotFound), true
	case stderrors.As(err, &denied):
		return tusd.NewError("ERR_PERMISSION_DENIED", err.Error(), http.StatusForbidden), true
	}
	return tusd.Error{}, false
}
