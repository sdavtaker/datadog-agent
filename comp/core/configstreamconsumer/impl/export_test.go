// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache License Version 2.0.
// This product includes software developed at Datadog (https://www.datadoghq.com/).
// Copyright 2025-present Datadog, Inc.

//go:build test

package configstreamconsumerimpl

import "testing"

// SetProcessSessionID stands in for the remoteagent component's RAR session for the test's duration.
func SetProcessSessionID(t testing.TB, sessionID string) {
	t.Helper()
	previous := processSessionID
	processSessionID = func() (string, bool) { return sessionID, true }
	t.Cleanup(func() { processSessionID = previous })
}
