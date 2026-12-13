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

package hookutil

import (
	"context"
	"encoding/base64"
	"fmt"
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type CipherSuite struct {
	suite.Suite
}

type recordingKeyCipher struct {
	testCipher
	key     []byte
	lookups [][2]int64
}

func (c *recordingKeyCipher) GetUnsafeKey(ezID, collectionID int64) []byte {
	c.lookups = append(c.lookups, [2]int64{ezID, collectionID})
	return c.key
}

func TestWriterPluginContext(t *testing.T) {
	paramtable.Init()
	previous := GetCipher()
	t.Cleanup(func() { storeCipher(previous) })
	properties := []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "17"}}
	for _, resolver := range []struct {
		name string
		get  func() ([]*commonpb.KeyValuePair, error)
	}{
		{"direct", func() ([]*commonpb.KeyValuePair, error) { return GetPluginContext(17, 23) }},
		{"collection properties", func() ([]*commonpb.KeyValuePair, error) { return GetStoragePluginContext(properties, 23) }},
	} {
		t.Run(resolver.name, func(t *testing.T) {
			for _, tc := range []struct {
				name          string
				missingPlugin bool
				key           []byte
			}{
				{name: "missing plugin", missingPlugin: true},
				{name: "empty key"},
				{name: "available key", key: []byte("\x00\xff0123456789abcdef0123456789abcd")},
			} {
				t.Run(tc.name, func(t *testing.T) {
					cipher := &recordingKeyCipher{key: tc.key}
					storeCipher(cipher)
					if tc.missingPlugin {
						storeCipher(nil)
					}

					context, err := resolver.get()
					if tc.key != nil {
						require.NoError(t, err)
						require.Equal(t, []*commonpb.KeyValuePair{{
							Key: CipherConfigUnsafeEZK, Value: "17:" + base64.StdEncoding.EncodeToString(cipher.key),
						}}, context)
					} else {
						require.Nil(t, context)
						require.ErrorIs(t, err, merr.ErrServiceUnavailable)
						if tc.missingPlugin {
							require.ErrorIs(t, err, errCipherPluginMissing)
						}
						require.True(t, merr.IsRetryableErr(err))
						require.NotEqual(t, "true", merr.Status(err).GetExtraInfo()["is_input_error"])
					}
					if !tc.missingPlugin {
						require.Equal(t, [][2]int64{{17, 23}}, cipher.lookups)
					}
				})
			}
		})
	}
}

func TestCipherSuite(t *testing.T) {
	suite.Run(t, new(CipherSuite))
}

func (s *CipherSuite) SetupSuite() {
	paramtable.Init()
}

func (s *CipherSuite) SetupTest() {
	initCipherOnce = sync.Once{}
	storeCipher(nil)
}

func (s *CipherSuite) TestGetCipherNil() {
	s.Nil(GetCipher())
}

func (s *CipherSuite) TestGetTestCipher() {
	InitTestCipher()
	cipher := GetCipher()
	s.NotNil(cipher)
	s.IsType(testCipher{}, cipher)

	ezID, collectionID := int64(1), int64(2)
	encryptor, safeKey, err := GetCipher().GetEncryptor(ezID, collectionID)
	s.NoError(err)
	s.Equal([]byte("safe key"), safeKey)

	plainText := []byte("test plain text")
	cipherText, err := encryptor.Encrypt(plainText)
	s.NoError(err)
	s.Equal(append(plainText, []byte(fmt.Sprintf("%d%d", ezID, collectionID))...), cipherText)

	decryptor, err := GetCipher().GetDecryptor(ezID, collectionID, safeKey)
	s.NoError(err)
	s.NotNil(decryptor)
	gotPlainText, err := decryptor.Decrypt(cipherText)
	s.NoError(err)
	s.Equal(plainText, gotPlainText)

	// test GetUnsafeKey
	s.Equal([]byte("unsafe key"), GetCipher().GetUnsafeKey(1, 2))
}

func (s *CipherSuite) TestGetEzByCollProperties() {
	collProperties := []*commonpb.KeyValuePair{
		{Key: common.EncryptionEzIDKey, Value: "123"},
	}
	result := GetEzByCollProperties(collProperties, 456)
	s.NotNil(result)
	s.Equal(int64(123), result.EzID)
	s.Equal(int64(456), result.CollectionID)

	emptyResult := GetEzByCollProperties([]*commonpb.KeyValuePair{}, 456)
	s.Nil(emptyResult)
}

func (s *CipherSuite) TestTidyDBCipherProperties() {
	InitTestCipher()
	// Test with encryption enabled and root key already present
	dbPropertiesWithRootKey := []*commonpb.KeyValuePair{
		{Key: common.EncryptionEnabledKey, Value: "true"},
		{Key: common.EncryptionRootKeyKey, Value: "existing-root-key"},
	}
	result, err := TidyDBCipherProperties(1, dbPropertiesWithRootKey)
	s.NoError(err)
	s.Equal(2, len(result))
	for _, kv := range result {
		switch kv.Key {
		case common.EncryptionEnabledKey:
			s.Fail("unexpected key")
		case common.EncryptionEzIDKey:
			s.Equal(kv.Value, "1")
		case common.EncryptionRootKeyKey:
			s.Equal(kv.Value, "existing-root-key")
		default:
			s.Fail("unexpected key")
		}
	}

	// Test with encryption enabled and test cipher available
	// Default rootkey is empty
	InitTestCipher()
	dbPropertiesWithoutRootKey := []*commonpb.KeyValuePair{
		{Key: common.EncryptionEnabledKey, Value: "true"},
	}
	result, err = TidyDBCipherProperties(1, dbPropertiesWithoutRootKey)
	s.Error(err)
	s.Nil(result)

	// Test without encryption enabled
	dbPropertiesWithoutEncryption := []*commonpb.KeyValuePair{}
	result, err = TidyDBCipherProperties(1, dbPropertiesWithoutEncryption)
	s.NoError(err)
	s.NotNil(result)
	s.Equal(dbPropertiesWithoutEncryption, result)
}

func (s *CipherSuite) TestIsDBEncryptionEnabled() {
	dbProperties := []*commonpb.KeyValuePair{
		{Key: common.EncryptionEnabledKey, Value: "true"},
	}
	s.False(IsDBEncrypted(dbProperties))

	dbProperties = []*commonpb.KeyValuePair{}
	s.False(IsDBEncrypted(dbProperties))

	dbProperties = []*commonpb.KeyValuePair{
		{Key: common.EncryptionEzIDKey, Value: "1"},
		{Key: common.EncryptionRootKeyKey, Value: "abc"},
	}
	s.True(IsDBEncrypted(dbProperties))
}

func (s *CipherSuite) TestTidyDBCipherPropertiesError() {
	// Reset cipher to nil to test error case
	storeCipher(nil)
	dbProperties := []*commonpb.KeyValuePair{
		{Key: common.EncryptionEnabledKey, Value: "true"},
	}
	_, err := TidyDBCipherProperties(1, dbProperties)
	s.Error(err)
	s.Equal(errCipherPluginMissing, err)
}

func (s *CipherSuite) TestTidyDBCipherPropertiesInvalidValue() {
	InitTestCipher()

	// Test invalid cipher.enabled values
	invalidValues := []string{"1", "0", "yes", "no", "enabled", "disabled", "on", "off", ""}
	for _, invalidValue := range invalidValues {
		props := []*commonpb.KeyValuePair{
			{Key: common.EncryptionEnabledKey, Value: invalidValue},
		}
		_, err := TidyDBCipherProperties(1, props)
		s.Error(err, "expected error for invalid value: %q", invalidValue)
		s.Contains(err.Error(), "invalid value")
		s.Contains(err.Error(), invalidValue)
	}

	// Test valid values should work (case-insensitive)
	validValues := []string{"true", "false", "True", "False", "TRUE", "FALSE", "TrUe", "FaLsE"}
	for _, validValue := range validValues {
		props := []*commonpb.KeyValuePair{
			{Key: common.EncryptionEnabledKey, Value: validValue},
			{Key: common.EncryptionRootKeyKey, Value: "some-key"},
		}
		_, err := TidyDBCipherProperties(1, props)
		s.NoError(err, "expected no error for valid value: %q", validValue)
	}
}

func (s *CipherSuite) TestTestCipherInit() {
	cipher := testCipher{}
	err := cipher.Init(map[string]string{"key": "value"})
	s.NoError(err)
}

func (s *CipherSuite) TestIsClusterEncryptionEnabled() {
	// Test when cipher is nil
	storeCipher(nil)
	s.False(IsClusterEncryptionEnabled())

	// Test when cipher is not nil
	InitTestCipher()
	s.True(IsClusterEncryptionEnabled())
}

func (s *CipherSuite) TestContainsCipherProperty() {
	tests := []struct {
		props    []*commonpb.KeyValuePair
		keys     []string
		expected bool
	}{
		{[]*commonpb.KeyValuePair{{Key: common.EncryptionEnabledKey, Value: "true"}}, nil, true},
		{[]*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "123"}}, nil, true},
		{[]*commonpb.KeyValuePair{{Key: common.EncryptionRootKeyKey, Value: "abc"}}, nil, true},
		{nil, []string{common.EncryptionEnabledKey}, true},
		{nil, []string{common.EncryptionEzIDKey}, true},
		{nil, []string{common.EncryptionRootKeyKey}, true},
		{[]*commonpb.KeyValuePair{{Key: "key1", Value: "value1"}}, []string{"others"}, false},
	}

	for _, test := range tests {
		s.Equal(test.expected, ContainsCipherProperties(test.props, test.keys))
	}
}

func (s *CipherSuite) TestBuildCipherInitConfig() {
	config := buildCipherInitConfig()
	s.NotNil(config)
	s.Contains(config, CipherConfigMilvusRoleName)
}

func (s *CipherSuite) TestReloadCipherConfig() {
	InitTestCipher()

	ctx := context.Background()
	err := reloadCipherConfig(ctx, "test.key", "oldValue", "newValue")
	s.NoError(err)

	storeCipher(nil)
	err = reloadCipherConfig(ctx, "test.key", "oldValue", "newValue")
	s.NoError(err)
}

func (s *CipherSuite) TestNewKmsConfigFields() {
	params := paramtable.GetCipherParams()

	s.NotNil(params.DefaultRootKey.GetValue())
	s.NotNil(params.KmsAwsRoleARN.GetValue())
	s.NotNil(params.KmsAwsExternalID.GetValue())
	s.NotNil(params.RotationPeriodInHours.GetValue())
	s.NotNil(params.UpdatePeriodInMinutes.GetValue())

	s.Equal("cipherPlugin.kms.defaultKey", params.DefaultRootKey.Key)
	s.Equal("cipherPlugin.kms.credentials.aws.roleARN", params.KmsAwsRoleARN.Key)
	s.Equal("cipherPlugin.kms.credentials.aws.externalID", params.KmsAwsExternalID.Key)
}

func (s *CipherSuite) TestAsMessageConfig() {
	ez := &EZ{EzID: 123, CollectionID: 456}
	config := ez.AsMessageConfig()
	s.NotNil(config)
	s.Equal(int64(123), config.EzID)
	s.Equal(int64(456), config.CollectionID)

	var nilEz *EZ
	s.Nil(nilEz.AsMessageConfig())
}

func (s *CipherSuite) TestRemoveEZByDBProperties() {
	storeCipher(nil)
	err := RemoveEZByDBProperties([]*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "1"}})
	s.NoError(err)

	InitTestCipher()
	err = RemoveEZByDBProperties([]*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "1"}})
	s.NoError(err)

	err = RemoveEZByDBProperties([]*commonpb.KeyValuePair{{Key: "other", Value: "value"}})
	s.NoError(err)

	err = RemoveEZByDBProperties([]*commonpb.KeyValuePair{})
	s.NoError(err)
}

func (s *CipherSuite) TestCreateEZByDBProperties() {
	storeCipher(nil)
	err := CreateEZByDBProperties([]*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "1"}})
	s.NoError(err)

	InitTestCipher()
	props := []*commonpb.KeyValuePair{
		{Key: common.EncryptionEzIDKey, Value: "123"},
		{Key: common.EncryptionRootKeyKey, Value: "test-root-key"},
	}
	err = CreateEZByDBProperties(props)
	s.NoError(err)

	err = CreateEZByDBProperties([]*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "1"}})
	s.NoError(err)

	err = CreateEZByDBProperties([]*commonpb.KeyValuePair{})
	s.NoError(err)
}

func (s *CipherSuite) TestGetEzByCollPropertiesInvalidValue() {
	props := []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "invalid"}}
	result := GetEzByCollProperties(props, 456)
	s.NotNil(result)
	s.Equal(int64(0), result.EzID)
	s.Equal(int64(456), result.CollectionID)
}

func (s *CipherSuite) TestTidyDBCipherPropertiesWithDefaultKey() {
	InitTestCipher()

	// Save original config and restore after test
	originalDefaultKey := paramtable.GetCipherParams().DefaultRootKey.GetValue()
	defer func() {
		paramtable.GetCipherParams().Save("cipherPlugin.kms.defaultKey", originalDefaultKey)
	}()

	// Test 1: defaultKey is empty, no cipher.enabled in request -> not encrypted
	paramtable.GetCipherParams().Save("cipherPlugin.kms.defaultKey", "")
	props := []*commonpb.KeyValuePair{
		{Key: "other.key", Value: "other.value"},
	}
	result, err := TidyDBCipherProperties(100, props)
	s.NoError(err)
	s.Equal(1, len(result))
	s.Equal("other.key", result[0].Key)
	// Verify no cipher properties
	for _, prop := range result {
		s.NotEqual(common.EncryptionEnabledKey, prop.Key)
		s.NotEqual(common.EncryptionEzIDKey, prop.Key)
		s.NotEqual(common.EncryptionRootKeyKey, prop.Key)
	}

	// Test 2: defaultKey is empty, cipher.enabled=false -> not encrypted
	props = []*commonpb.KeyValuePair{
		{Key: common.EncryptionEnabledKey, Value: "false"},
		{Key: "other.key", Value: "other.value"},
	}
	result, err = TidyDBCipherProperties(101, props)
	s.NoError(err)
	// Verify no cipher properties
	s.False(IsDBEncrypted(result))
	for _, prop := range result {
		s.NotEqual(common.EncryptionEnabledKey, prop.Key)
		s.NotEqual(common.EncryptionEzIDKey, prop.Key)
		s.NotEqual(common.EncryptionRootKeyKey, prop.Key)
	}

	// Test 3: defaultKey is empty, cipher.enabled=true, user provides key -> encrypted with user key
	props = []*commonpb.KeyValuePair{
		{Key: common.EncryptionEnabledKey, Value: "true"},
		{Key: common.EncryptionRootKeyKey, Value: "user-key"},
		{Key: "other.key", Value: "other.value"},
	}
	result, err = TidyDBCipherProperties(102, props)
	s.NoError(err)
	// only has ezID and key
	s.False(hasKeyValue(result, common.EncryptionEnabledKey, "true"))
	s.True(hasKeyValue(result, common.EncryptionEzIDKey, "102"))
	s.True(hasKeyValue(result, common.EncryptionRootKeyKey, "user-key"))
	s.True(hasKeyValue(result, "other.key", "other.value"))

	// Test 4: defaultKey is empty, cipher.enabled=true, no user key -> error
	props = []*commonpb.KeyValuePair{
		{Key: common.EncryptionEnabledKey, Value: "true"},
	}
	_, err = TidyDBCipherProperties(103, props)
	s.Error(err)
	s.Contains(err.Error(), "no key provided")

	// Test 5: defaultKey is set, no cipher.enabled in request -> encrypted with defaultKey
	paramtable.GetCipherParams().Save("cipherPlugin.kms.defaultKey", "default-kms-key")
	props = []*commonpb.KeyValuePair{
		{Key: "other.key", Value: "other.value"},
	}
	result, err = TidyDBCipherProperties(104, props)
	s.NoError(err)
	s.True(IsDBEncrypted(result))
	s.False(hasKeyValue(result, common.EncryptionEnabledKey, "true"))
	s.True(hasKeyValue(result, common.EncryptionEzIDKey, "104"))
	s.True(hasKeyValue(result, common.EncryptionRootKeyKey, "default-kms-key"))
	s.True(hasKeyValue(result, "other.key", "other.value"))

	// Test 6: defaultKey is set, cipher.enabled=false -> not encrypted
	props = []*commonpb.KeyValuePair{
		{Key: common.EncryptionEnabledKey, Value: "false"},
		{Key: "other.key", Value: "other.value"},
	}
	result, err = TidyDBCipherProperties(105, props)
	s.NoError(err)
	// Verify no cipher properties
	s.False(IsDBEncrypted(result))
	for _, prop := range result {
		s.NotEqual(common.EncryptionEzIDKey, prop.Key)
		s.NotEqual(common.EncryptionRootKeyKey, prop.Key)
	}
	s.True(hasKeyValue(result, "other.key", "other.value"))

	// Test 7: defaultKey is set, cipher.enabled=true with user key -> encrypted with user key
	props = []*commonpb.KeyValuePair{
		{Key: common.EncryptionEnabledKey, Value: "true"},
		{Key: common.EncryptionRootKeyKey, Value: "user-override-key"},
		{Key: "other.key", Value: "other.value"},
	}
	result, err = TidyDBCipherProperties(106, props)
	s.NoError(err)
	s.True(IsDBEncrypted(result))
	s.False(hasKeyValue(result, common.EncryptionEnabledKey, "true"))
	s.True(hasKeyValue(result, common.EncryptionEzIDKey, "106"))
	s.True(hasKeyValue(result, common.EncryptionRootKeyKey, "user-override-key"))
	s.True(hasKeyValue(result, "other.key", "other.value"))

	// Test 8: defaultKey is set, cipher.enabled=true without user key -> encrypted with defaultKey
	props = []*commonpb.KeyValuePair{
		{Key: common.EncryptionEnabledKey, Value: "true"},
		{Key: "other.key", Value: "other.value"},
	}
	result, err = TidyDBCipherProperties(107, props)
	s.NoError(err)
	s.True(IsDBEncrypted(result))
	s.False(hasKeyValue(result, common.EncryptionEnabledKey, "true"))
	s.True(hasKeyValue(result, common.EncryptionEzIDKey, "107"))
	s.True(hasKeyValue(result, common.EncryptionRootKeyKey, "default-kms-key"))
	s.True(hasKeyValue(result, "other.key", "other.value"))

	// Test 9: defaultKey is set, user provides key, no cipher.enabled -> encrypted with user key
	// This tests that user key overrides defaultKey even when cipher.enabled is not specified
	props = []*commonpb.KeyValuePair{
		{Key: common.EncryptionRootKeyKey, Value: "user-custom-key"},
		{Key: "other.key", Value: "other.value"},
	}
	result, err = TidyDBCipherProperties(108, props)
	s.NoError(err)
	s.True(IsDBEncrypted(result))
	s.False(hasKeyValue(result, common.EncryptionEnabledKey, "true"))
	s.True(hasKeyValue(result, common.EncryptionEzIDKey, "108"))
	s.True(hasKeyValue(result, common.EncryptionRootKeyKey, "user-custom-key"))
	s.True(hasKeyValue(result, "other.key", "other.value"))
}

// Helper function to check if a key-value pair exists in the result
func hasKeyValue(props []*commonpb.KeyValuePair, key, value string) bool {
	for _, prop := range props {
		if prop.Key == key && prop.Value == value {
			return true
		}
	}
	return false
}

func unregisterCipherCallbacks() {
	params := paramtable.GetCipherParams()
	params.DefaultRootKey.UnregisterCallback()
	params.KmsAwsRoleARN.UnregisterCallback()
	params.KmsAwsExternalID.UnregisterCallback()
	params.RotationPeriodInHours.UnregisterCallback()
	params.UpdatePeriodInMinutes.UnregisterCallback()
}

func (s *CipherSuite) TestRegisterCallback() {
	initCipherOnce = sync.Once{}
	storeCipher(nil)
	InitTestCipher()
	defer unregisterCipherCallbacks()

	registerCallback()

	ctx := context.Background()
	err := reloadCipherConfig(ctx, "test.key", "old", "new")
	s.NoError(err)
}

type cipherInitRecorder struct {
	testCipher
	key    string
	values []string
}

func (c *cipherInitRecorder) Init(config map[string]string) error {
	c.values = append(c.values, config[c.key])
	return nil
}

func (s *CipherSuite) TestUpdatePeriodReloadsCipher() {
	const key = "cipherPlugin.updatePeriodInMinutes"
	params := paramtable.GetCipherParams()
	previous := params.UpdatePeriodInMinutes.GetValue()
	updated := strconv.Itoa(params.UpdatePeriodInMinutes.GetAsInt() + 1)
	c := &cipherInitRecorder{key: key}
	defer SetTestCipher(c)()
	defer func() {
		s.Require().NoError(params.Save(key, previous))
		s.Require().NoError(params.Reset(key))
	}()
	defer unregisterCipherCallbacks()

	registerCallback()
	s.Require().NoError(params.Save(key, updated))
	s.Equal([]string{updated}, c.values)
}

func (s *CipherSuite) TestGetEzByCollPropertiesNotFound() {
	props := []*commonpb.KeyValuePair{
		{Key: "other_key", Value: "value"},
	}
	result := GetEzByCollProperties(props, 456)
	s.Nil(result)
}

func (s *CipherSuite) TestBackupEZ() {
	storeCipher(nil)
	_, err := BackupEZ(123)
	s.Error(err)
	s.Equal(errCipherPluginMissing, err)

	InitTestCipher()
	_, err = BackupEZ(123)
	s.Error(err)
	s.Contains(err.Error(), "does not support backup operation")
}

func (s *CipherSuite) TestBackupEZKFromDBProperties() {
	storeCipher(nil)
	props := []*commonpb.KeyValuePair{
		{Key: common.EncryptionEzIDKey, Value: "123"},
		{Key: common.EncryptionRootKeyKey, Value: "abc-key"},
	}
	_, err := BackupEZKFromDBProperties(props)
	s.Error(err)
	s.Equal(errCipherPluginMissing, err)

	props = []*commonpb.KeyValuePair{
		{Key: common.EncryptionRootKeyKey, Value: "abc-key"},
	}
	_, err = BackupEZKFromDBProperties(props)
	s.Error(err)
	s.Contains(err.Error(), "not an encryption zone")

	props = []*commonpb.KeyValuePair{
		{Key: common.EncryptionRootKeyKey, Value: "abc-key"},
		{Key: common.EncryptionEzIDKey, Value: "fack"},
	}
	_, err = BackupEZKFromDBProperties(props)
	s.Error(err)
	s.Contains(err.Error(), "no ezID found")
}

func (s *CipherSuite) TestBackupZoneFromArtifact() {
	for _, invalid := range []string{"invalid-base64", base64.StdEncoding.EncodeToString([]byte("not-json"))} {
		_, err := GetEzIDByImportEzk(invalid)
		s.Error(err)
	}
	zone, err := GetEzIDByImportEzk(base64.StdEncoding.EncodeToString([]byte(`{"ez_id":123}`)))
	s.NoError(err)
	s.EqualValues(123, zone)
}

func (s *CipherSuite) TestIsEncryptionEnabled() {
	storeCipher(nil)
	s.False(IsClusterEncryptionEnabled())

	InitTestCipher()
	s.True(IsClusterEncryptionEnabled())
}

func (s *CipherSuite) TestParseEzIDFromProperties() {
	props := []*commonpb.KeyValuePair{
		{Key: common.EncryptionEzIDKey, Value: "123"},
	}
	ezID, found := ParseEzIDFromProperties(props)
	s.True(found)
	s.Equal(int64(123), ezID)

	props = []*commonpb.KeyValuePair{
		{Key: "other_key", Value: "value"},
	}
	ezID, found = ParseEzIDFromProperties(props)
	s.False(found)
	s.Equal(int64(0), ezID)

	props = []*commonpb.KeyValuePair{
		{Key: common.EncryptionEzIDKey, Value: "invalid"},
	}
	ezID, found = ParseEzIDFromProperties(props)
	s.False(found)
	s.Equal(int64(0), ezID)
}

func (s *CipherSuite) TestCreateEZ() {
	storeCipher(nil)
	err := CreateEZ(123, "test-kms-key")
	s.NoError(err)

	InitTestCipher()
	err = CreateEZ(456, "test-kms-key")
	s.NoError(err)
}

func (s *CipherSuite) TestCreateLocalEZ() {
	storeCipher(nil)
	err := CreateLocalEZ(123, "test-encryption-key")
	s.NoError(err)

	InitTestCipher()
	err = CreateLocalEZ(456, "test-encryption-key")
	s.NoError(err)
}

func (s *CipherSuite) TestRemoveEZ() {
	storeCipher(nil)
	err := RemoveEZ(123)
	s.NoError(err)

	InitTestCipher()
	err = RemoveEZ(456)
	s.NoError(err)
}

func TestCollectionWriterContextUsesTargetIdentity(t *testing.T) {
	paramtable.Init()
	previous := GetCipher()
	t.Cleanup(func() { storeCipher(previous) })
	properties := []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "17"}}
	for _, tc := range []struct {
		name          string
		missingPlugin bool
		key           []byte
	}{
		{name: "missing plugin", missingPlugin: true},
		{name: "empty key"},
		{name: "available key", key: []byte("\x00\xff0123456789abcdef0123456789abcd")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cipher := &recordingKeyCipher{key: tc.key}
			storeCipher(cipher)
			if tc.missingPlugin {
				storeCipher(nil)
			}
			ctx, err := GetCollectionPluginContext(properties, 23)
			if tc.key != nil {
				require.NoError(t, err)
				require.NotNil(t, ctx)
				require.Equal(t, int64(17), ctx.GetEncryptionZoneId())
				require.Equal(t, int64(23), ctx.GetCollectionId())
				require.Equal(t, base64.StdEncoding.EncodeToString(cipher.key), ctx.GetEncryptionKey())
			} else {
				require.Nil(t, ctx)
				require.ErrorIs(t, err, merr.ErrServiceUnavailable)
				if tc.missingPlugin {
					require.ErrorIs(t, err, errCipherPluginMissing)
				}
				require.True(t, merr.IsRetryableErr(err))
				require.NotEqual(t, "true", merr.Status(err).GetExtraInfo()["is_input_error"])
			}
			if !tc.missingPlugin {
				require.Equal(t, [][2]int64{{17, 23}}, cipher.lookups)
			}

			cipher.lookups = nil
			plain, err := GetCollectionPluginContext(nil, 23)
			require.NoError(t, err)
			require.Nil(t, plain)
			wireContext, err := GetStoragePluginContext(nil, 23)
			require.NoError(t, err)
			require.Nil(t, wireContext)
			require.Empty(t, cipher.lookups, "plaintext collections do not need a writer key")
		})
	}
}

func TestExplicitTaskContextCannotBecomePlaintext(t *testing.T) {
	paramtable.Init()
	previous := GetCipher()
	t.Cleanup(func() { storeCipher(previous) })
	storeCipher(nil)
	key := []byte("0123456789abcdef0123456789abcdef")
	taskContext := []*commonpb.KeyValuePair{{
		Key: CipherConfigUnsafeEZK, Value: encodeEZContext(17, key),
	}}
	t.Run("registration requires a receiver plugin", func(t *testing.T) {
		err := RegisterEZsFromPluginContext(taskContext)
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
		require.ErrorIs(t, err, errCipherPluginMissing)
		require.True(t, merr.IsRetryableErr(err))
		require.NoError(t, RegisterEZsFromPluginContext(nil))
	})
	t.Run("native context preserves explicit encryption intent", func(t *testing.T) {
		ctx, err := GetCPluginContext(taskContext, 23)
		require.NoError(t, err)
		require.NotNil(t, ctx)
		require.Equal(t, int64(17), ctx.GetEncryptionZoneId())
		require.Equal(t, int64(23), ctx.GetCollectionId())
		require.Equal(t, base64.StdEncoding.EncodeToString(key), ctx.GetEncryptionKey())
		plain, err := GetCPluginContext(nil, 23)
		require.NoError(t, err)
		require.Nil(t, plain)
	})
}
