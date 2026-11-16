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
	"fmt"
	"os"

	"go.opentelemetry.io/otel/trace"
)

const blockLifecycleEnv = "LLMD_KV_BLOCK_LIFECYCLE_TRACING"

// BlockLifecycleEnabled gates high-volume block identities independently of sampling.
func BlockLifecycleEnabled(span trace.Span) bool {
	return span.IsRecording() && os.Getenv(blockLifecycleEnv) == "true"
}

func validateBlockLifecycleConfig() error {
	value := os.Getenv(blockLifecycleEnv)
	if value != "" && value != "true" && value != "false" {
		return fmt.Errorf("%s must be true or false, got %q", blockLifecycleEnv, value)
	}
	return nil
}
