// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache License Version 2.0.
// This product includes software developed at Datadog (https://www.datadoghq.com/).
// Copyright 2026-present Datadog, Inc.

//go:build kubeapiserver

package cluster

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type boolConfig map[string]bool

func (c boolConfig) GetBool(key string) bool { return c[key] }

func TestIsLeaderIsFalseWithoutErrorWhenLeaderElectionIsOff(t *testing.T) {
	leader, err := IsLeader(boolConfig{"leader_election": false})

	require.NoError(t, err)
	assert.False(t, leader)
}
