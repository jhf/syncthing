// Copyright (C) 2014 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package protocol

import "errors"

var (
	ErrGeneric    = errors.New("generic error")
	ErrNoSuchFile = errors.New("no such file")
	ErrInvalid    = errors.New("file is invalid")
	ErrDeferred   = errors.New("deferred by peer")
)

// DeferredError is a request the peer declined to serve for now, with its
// reason (for example "expensive" when its network costs data). It wraps
// ErrDeferred.
type DeferredError struct{ Reason string }

func (e *DeferredError) Error() string {
	if e.Reason == "" {
		return ErrDeferred.Error()
	}
	return ErrDeferred.Error() + ": " + e.Reason
}

func (e *DeferredError) Unwrap() error { return ErrDeferred }

// maxDeferredReason bounds the reason carried in a deferred response.
const maxDeferredReason = 64

func codeToError(code ErrorCode) error {
	switch code {
	case ErrorCodeNoError:
		return nil
	case ErrorCodeNoSuchFile:
		return ErrNoSuchFile
	case ErrorCodeInvalidFile:
		return ErrInvalid
	case ErrorCodeDeferred:
		return ErrDeferred
	default:
		return ErrGeneric
	}
}

// responseError is codeToError plus the reason a deferred response
// carries in its data.
func responseError(code ErrorCode, data []byte) error {
	if code == ErrorCodeDeferred {
		return &DeferredError{Reason: string(data[:min(len(data), maxDeferredReason)])}
	}
	return codeToError(code)
}

// deferredReason returns the reason to send with a deferred response.
func deferredReason(err error) []byte {
	if de, ok := errors.AsType[*DeferredError](err); ok {
		return []byte(de.Reason[:min(len(de.Reason), maxDeferredReason)])
	}
	return nil
}

func errorToCode(err error) ErrorCode {
	switch {
	case err == nil:
		return ErrorCodeNoError
	case errors.Is(err, ErrNoSuchFile):
		return ErrorCodeNoSuchFile
	case errors.Is(err, ErrInvalid):
		return ErrorCodeInvalidFile
	case errors.Is(err, ErrDeferred):
		return ErrorCodeDeferred
	default:
		return ErrorCodeGeneric
	}
}
