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

package utils

import (
	"bytes"
	"io"
	"net"

	"github.com/soheilhy/cmux"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

var startsWithTLSHandshake = cmux.TLS()

// plaintextOrTLSCreds accepts mixed TLS and plaintext clients on the same port,
// so internal TLS can be switched on or off with rolling restarts.
type plaintextOrTLSCreds struct {
	credentials.TransportCredentials
}

func newPlaintextOrTLSCreds(tlsCreds credentials.TransportCredentials) credentials.TransportCredentials {
	return &plaintextOrTLSCreds{TransportCredentials: tlsCreds}
}

func (c *plaintextOrTLSCreds) ServerHandshake(rawConn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	var sniffedBytes bytes.Buffer
	isTLS := startsWithTLSHandshake(io.TeeReader(rawConn, &sniffedBytes))
	conn := &replayedConn{Conn: rawConn, reader: io.MultiReader(&sniffedBytes, rawConn)}
	if isTLS {
		return c.TransportCredentials.ServerHandshake(conn)
	}
	return insecure.NewCredentials().ServerHandshake(conn)
}

func (c *plaintextOrTLSCreds) Clone() credentials.TransportCredentials {
	return newPlaintextOrTLSCreds(c.TransportCredentials.Clone())
}

type replayedConn struct {
	net.Conn
	reader io.Reader
}

func (c *replayedConn) Read(b []byte) (int, error) {
	return c.reader.Read(b)
}
