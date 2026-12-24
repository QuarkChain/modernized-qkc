// Copyright 2026-2027 The quarkchain Authors
// This file is part of the quarkchain library.
//
// The quarkchain library is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// The quarkchain library is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with the quarkchain library. If not, see <http://www.gnu.org/licenses/>.

package wire

import (
	"errors"
	"fmt"
	"testing"
)

// TestErrorCode checks that wrapped business rejections keep the peer's code
// and handler failures reach the caller as the original error.
func TestErrorCode(t *testing.T) {
	rejected := &RemoteError{Code: 0xdeadbeef}
	if got, want := rejected.Error(), "remote error code 0xdeadbeef"; got != want {
		t.Fatalf("RemoteError.Error() = %q, want %q", got, want)
	}
	handlerErr := fmt.Errorf("handling request: %w", errors.New("failed"))
	for _, tc := range []struct {
		name     string
		err      error
		wantCode uint32
		wantErr  error
	}{
		{"success", nil, 0, nil},
		{"remote", rejected, 0xdeadbeef, nil},
		{"wrapped remote", fmt.Errorf("sync failed: %w", rejected), 0xdeadbeef, nil},
		{"handler failure", handlerErr, 0, handlerErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, err := ErrorCode(tc.err)
			if code != tc.wantCode || err != tc.wantErr {
				t.Fatalf("ErrorCode(%v) = (%#x, %v), want (%#x, %v)", tc.err, code, err, tc.wantCode, tc.wantErr)
			}
		})
	}
}
