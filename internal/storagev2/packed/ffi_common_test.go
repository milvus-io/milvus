// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build test

package packed

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestHandleLoonFFIResult(t *testing.T) {
	const aws = "AWS Error UNKNOWN (HTTP status 400) during UploadPart operation: Unable to parse ExceptionName: "
	const upload = "ERROR: Internal error(code 3) details: IOError: When uploading part for key " +
		"'<root>/insert_log/<coll>/<part>/<seg>/_data/<file>.parquet' in bucket '<bucket>': " +
		aws + "IncompleteBody Message: The request body terminated unexpectedly"

	require.NoError(t, HandleLoonFFIResult(testLoonSuccess()))
	err := HandleLoonFFIResult(testLoonResult(testLoonArrow, upload))
	require.ErrorIs(t, err, ErrLoonTransient)
	require.NotErrorIs(t, err, ErrLoonPermanent)
	require.ErrorContains(t, err, "code=3")
	require.ErrorContains(t, err, upload)

	require.ErrorIs(t, HandleLoonFFIResult(testLoonResult(testLoonArrow, "IOError: "+aws+"MalformedXML")), ErrLoonPermanent)
	require.ErrorIs(t, HandleLoonFFIResult(testLoonResult(testLoonArrow, "Invalid: "+aws+"IncompleteBody")), ErrLoonPermanent)
	require.ErrorIs(t, HandleLoonFFIResult(testLoonResult(testLoonAccessDenied, upload)), ErrLoonPermanent)
	require.ErrorIs(t, HandleLoonFFIResult(testLoonResult(testLoonNotFound, upload)), ErrLoonPermanent)
	require.ErrorIs(t, HandleLoonFFIResult(testLoonResult(testLoonInvalidArgs, upload)), ErrLoonPermanent)
	require.ErrorIs(t, HandleLoonFFIResult(testLoonResult(testLoonNetwork, "network failure")), ErrLoonTransient)
}
