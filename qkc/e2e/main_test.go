// Copyright 2026 The go-ethereum Authors
// This file is part of go-ethereum.
//
// go-ethereum is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// go-ethereum is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with go-ethereum. If not, see <http://www.gnu.org/licenses/>.

//go:build unix

package e2e

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"

	"github.com/ethereum/go-ethereum/internal/reexec"
	clustertest "github.com/ethereum/go-ethereum/qkc/test"
)

func TestMain(m *testing.M) {
	if reexec.Init() {
		return
	}
	var binDir string
	clusterExecutable = sync.OnceValues(func() (string, error) {
		var err error
		binDir, err = os.MkdirTemp("", "qkc-e2e-bin-")
		if err != nil {
			return "", err
		}
		return clustertest.Build(context.Background(), "../..", binDir)
	})
	code := m.Run()
	if binDir != "" {
		if err := os.RemoveAll(binDir); err != nil {
			fmt.Fprintln(os.Stderr, err)
			code = 1
		}
	}
	os.Exit(code)
}
