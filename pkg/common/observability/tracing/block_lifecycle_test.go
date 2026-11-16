// Copyright 2026 The llm-d Authors.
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

package tracing

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace/noop"
)

func TestBlockLifecycleConfig(t *testing.T) {
	for _, value := range []string{"", "true", "false"} {
		t.Setenv(blockLifecycleEnv, value)
		require.NoError(t, validateBlockLifecycleConfig())
	}
	t.Setenv(blockLifecycleEnv, "tru")
	require.ErrorContains(t, validateBlockLifecycleConfig(), blockLifecycleEnv)
	_, span := noop.NewTracerProvider().Tracer("test").Start(t.Context(), "noop")
	require.False(t, BlockLifecycleEnabled(span))
}
