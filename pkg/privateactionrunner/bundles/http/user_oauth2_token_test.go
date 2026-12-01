// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache License Version 2.0.
// This product includes software developed at Datadog (https://www.datadoghq.com/).
// Copyright 2026-present Datadog, Inc.

package com_datadoghq_http

import (
	"context"
	"crypto/ecdh"
	"crypto/hpke"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/DataDog/datadog-agent/pkg/privateactionrunner/adapters/config"
	"github.com/DataDog/datadog-agent/pkg/privateactionrunner/libs/encryptioncontext"
	"github.com/DataDog/datadog-agent/pkg/privateactionrunner/libs/privateconnection"
	"github.com/DataDog/datadog-agent/pkg/privateactionrunner/types"
)

// sealedInputs seals raw-mode secret inputs as wf-actions-server does for
// ExecuteOboWithSecretInputs, and stores the key as prepareEncryption would.
func sealedInputs(t *testing.T, store *encryptioncontext.Store, inputs map[string]interface{}, secrets interface{}) map[string]interface{} {
	t.Helper()
	privateKey, err := hpke.DHKEM(ecdh.P256()).GenerateKey()
	require.NoError(t, err)
	store.Set("ctx-1", privateKey)
	plaintext, err := json.Marshal(secrets)
	require.NoError(t, err)
	// Same info bytes as libs/encryptioncontext.
	sealed, err := hpke.Seal(privateKey.PublicKey(), hpke.HKDFSHA256(), hpke.AES256GCM(), []byte("dd-par-per-task-secret-input"), plaintext)
	require.NoError(t, err)
	inputs["encryptionContext"] = map[string]interface{}{"keyType": encryptioncontext.KeyTypeHPKE, "encryptionContextId": "ctx-1"}
	inputs["encryptedCredentials"] = base64.StdEncoding.EncodeToString(sealed)
	return inputs
}

func requestTask(inputs map[string]interface{}) *types.Task {
	task := &types.Task{}
	task.Data.Attributes = &types.Attributes{BundleID: "com.datadoghq.http", Name: "request", Inputs: inputs, SecDatadogHeaderValue: "sec-value"}
	return task
}

// userTokenConnection is an OAUTH2_USER_TOKEN connection as the resolver
// returns it, with the Authorization header opened from the task's connection.
func userTokenConnection(baseURL, authorization string) *privateconnection.PrivateCredentials {
	return &privateconnection.PrivateCredentials{
		Type:          privateconnection.UserOAuth2TokenAuthType,
		HttpDetails:   privateconnection.HttpDetails{BaseURL: baseURL},
		Authorization: authorization,
	}
}

func TestRequestUserOAuth2SendsTokenOnItsHost(t *testing.T) {
	var gotAuthorization, gotTemplated string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuthorization, gotTemplated = r.Header.Get("Authorization"), r.Header.Get("X-Templated")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer server.Close()
	connection := userTokenConnection(server.URL, "Bearer user-token")
	connection.HttpDetails.Headers = []privateconnection.PrivateCredentialsToken{{Name: "X-Templated", Value: "{{ Authorization }}"}}

	handler := NewHttpRequestAction(&config.Config{HTTPTimeout: 5 * time.Second})
	output, err := handler.Run(context.Background(), requestTask(map[string]interface{}{"verb": "GET", "url": server.URL + "/mcp"}), connection)
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, output.(*RequestOutputs).Status)
	assert.Equal(t, "Bearer user-token", gotAuthorization)
	assert.NotContains(t, gotTemplated, "user-token", "templates must not read the user's token")
}

func TestRequestUserOAuth2Refuses(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("no request expected") }))
	defer server.Close()

	for _, test := range []struct {
		name       string
		inputs     map[string]interface{}
		credential *privateconnection.PrivateCredentials
		want       string
	}{
		{
			name:       "another host",
			inputs:     map[string]interface{}{"verb": "GET", "url": server.URL},
			credential: userTokenConnection("https://mcp.internal", "Bearer user-token"),
			want:       "does not match base URL",
		},
		{
			name:       "plain Authorization in the inputs",
			inputs:     map[string]interface{}{"verb": "GET", "url": server.URL, "requestHeaders": []Header{{Key: "authorization", Value: []string{"Bearer plain"}}}},
			credential: userTokenConnection(server.URL, "Bearer user-token"),
			want:       "takes Authorization only from its sealed token",
		},
		{
			name:   "Authorization in the connection headers",
			inputs: map[string]interface{}{"verb": "GET", "url": server.URL},
			credential: func() *privateconnection.PrivateCredentials {
				connection := userTokenConnection(server.URL, "Bearer user-token")
				connection.HttpDetails.Headers = []privateconnection.PrivateCredentialsToken{{Name: "Authorization", Value: "Bearer connection"}}
				return connection
			}(),
			want: "takes Authorization only from its sealed token",
		},
		{
			name:       "no token",
			inputs:     map[string]interface{}{"verb": "GET", "url": server.URL},
			credential: userTokenConnection(server.URL, ""),
			want:       "has no token",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := NewHttpRequestAction(&config.Config{HTTPTimeout: 5 * time.Second}).Run(context.Background(), requestTask(test.inputs), test.credential)
			require.ErrorContains(t, err, test.want)
		})
	}
}

func TestRequestUserOAuth2RedirectStaysOnItsHost(t *testing.T) {
	origin, _, followed := redirectingServers(t)
	_, err := NewHttpRequestAction(&config.Config{HTTPTimeout: 5 * time.Second}).Run(context.Background(), requestTask(map[string]interface{}{"verb": "GET", "url": origin.URL}), userTokenConnection(origin.URL, "Bearer user-token"))
	require.ErrorContains(t, err, "redirect url does not match base URL")
	assert.False(t, *followed)
}

// In raw mode, a user OAuth2 connection's token may only go to the connection's
// host, and only from the connection.
func TestRawRequestUserOAuth2StaysOnItsHost(t *testing.T) {
	var gotAuthorization string
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		gotAuthorization = r.Header.Get("Authorization")
	}))
	defer server.Close()

	output, err := runRawRequest(t, []*httptest.Server{server}, map[string]interface{}{"method": "GET", "url": server.URL}, userTokenConnection(server.URL, "Bearer user-token"))
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, output.Status)
	assert.Equal(t, "Bearer user-token", gotAuthorization)

	_, err = runRawRequest(t, []*httptest.Server{server}, map[string]interface{}{"method": "POST", "url": server.URL + "/token"}, userTokenConnection("https://mcp.internal", "Bearer user-token"))
	require.ErrorContains(t, err, "only sends the user's token to its base URL")

	_, err = runRawRequest(t, []*httptest.Server{server}, map[string]interface{}{"method": "GET", "url": server.URL, "headers": map[string]interface{}{"Authorization": []string{"Bearer plain"}}}, userTokenConnection(server.URL, "Bearer user-token"))
	require.ErrorContains(t, err, "takes Authorization only from its sealed token")

	// A sealed raw-mode Authorization can't replace the connection's either.
	store := encryptioncontext.NewStore()
	rawSecrets := RawSecretInputs{Headers: map[string][]string{"Authorization": {"Bearer other"}}}
	_, err = runRawRequestWithStore(t, []*httptest.Server{server}, sealedInputs(t, store, map[string]interface{}{"method": "GET", "url": server.URL}, rawSecrets), userTokenConnection(server.URL, "Bearer user-token"), store)
	require.ErrorContains(t, err, "both the request and the connection set Authorization")
}
