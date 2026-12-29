// Copyright 2026 The Kubeflow Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package resource

import (
	"context"
	"testing"

	kfpauth "github.com/kubeflow/pipelines/backend/src/apiserver/auth"
	"github.com/kubeflow/pipelines/backend/src/common/util"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
)

type stubAuthenticator struct {
	identity string
	err      error
	calls    int
}

func (s *stubAuthenticator) GetUserIdentity(ctx context.Context) (string, error) {
	s.calls++
	return s.identity, s.err
}

// A TokenReview Unavailable (RBAC-denied or unreachable TokenReview API)
// must not mask the identity-header authenticator behind it: deployments
// that forward an unreviewable bearer token alongside the header should
// still authenticate via the header.
func TestAuthenticateWithFallsThroughOnTokenReviewUnavailable(t *testing.T) {
	manager := &ResourceManager{}
	unavailable := &stubAuthenticator{
		err: util.NewUnavailableError("token review unavailable"),
	}
	header := &stubAuthenticator{identity: "tenant@example.com"}

	identity, err := manager.authenticateWith(
		context.Background(),
		[]kfpauth.Authenticator{unavailable, header},
	)
	require.NoError(t, err)
	assert.Equal(t, "tenant@example.com", identity)
	assert.Equal(t, 1, unavailable.calls)
	assert.Equal(t, 1, header.calls)
}

// When no authenticator succeeds and one of them was Unavailable, the
// caller gets Unavailable (503), not a generic Unauthenticated.
func TestAuthenticateWithReturnsUnavailableWhenNoneSucceeds(t *testing.T) {
	manager := &ResourceManager{}
	unavailable := &stubAuthenticator{
		err: util.NewUnavailableError("token review unavailable"),
	}

	identity, err := manager.authenticateWith(
		context.Background(),
		[]kfpauth.Authenticator{unavailable},
	)
	require.Error(t, err)
	assert.Empty(t, identity)
	assert.True(t, util.IsUserErrorCodeMatch(err, codes.Unavailable), "expected Unavailable, got %v", err)
}
