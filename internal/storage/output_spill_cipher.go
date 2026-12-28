// Licensed to the LF AI & Data foundation under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

package storage

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"os"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/ipc"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Staging is private to one execution. The key and record offsets never
// leave memory. Each record can be authenticated and read independently.
type sealedSpill struct {
	aead    cipher.AEAD
	offsets []int64
}

func newSealedSpill() (*sealedSpill, error) {
	var key [32]byte
	rand.Read(key[:])
	block, err := aes.NewCipher(key[:])
	clear(key[:])
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, err
	}
	return &sealedSpill{aead: aead, offsets: []int64{0}}, nil
}

func (s *sealedSpill) write(file *os.File, record arrow.Record) error {
	var buf bytes.Buffer
	writer := ipc.NewWriter(&buf, ipc.WithSchema(record.Schema()))
	if err := writer.Write(record); err != nil {
		_ = writer.Close()
		return err
	}
	if err := writer.Close(); err != nil {
		return err
	}
	i := len(s.offsets) - 1
	data := s.aead.Seal(buf.Bytes()[:0], nil, buf.Bytes(), binary.LittleEndian.AppendUint64(nil, uint64(i)))
	n, err := file.Write(data)
	if err != nil {
		return err
	}
	s.offsets = append(s.offsets, s.offsets[i]+int64(n))
	return nil
}

func (s *sealedSpill) read(file *os.File, i int) (arrow.Record, error) {
	data := make([]byte, s.offsets[i+1]-s.offsets[i])
	if _, err := file.ReadAt(data, s.offsets[i]); err != nil {
		return nil, err
	}
	plain, err := s.aead.Open(data[:0], nil, data, binary.LittleEndian.AppendUint64(nil, uint64(i)))
	if err != nil {
		return nil, err
	}
	reader, err := ipc.NewReader(bytes.NewReader(plain))
	if err != nil {
		return nil, err
	}
	defer reader.Release()
	if !reader.Next() {
		if err := reader.Err(); err != nil {
			return nil, err
		}
		return nil, merr.WrapErrDataIntegrityMsg("missing staged record %d", i)
	}
	record := reader.Record()
	record.Retain()
	return record, nil
}
