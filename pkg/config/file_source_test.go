package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTestConfigRefreshKeepsLastValidValues(t *testing.T) {
	file := filepath.Join(t.TempDir(), "_test.yaml")
	require.NoError(t, os.WriteFile(file, []byte("log: {level: debug}\n"), 0o600))
	source := NewFileSource(&FileInfo{Files: []string{file}})
	t.Cleanup(source.Close)
	_, err := source.GetConfigurations()
	require.NoError(t, err)

	require.NoError(t, os.WriteFile(file, []byte("log: [\n"), 0o600))
	_, err = source.GetConfigurations()
	require.Error(t, err)
	level, err := source.GetConfigurationByKey("log.level")
	require.NoError(t, err)
	assert.Equal(t, "debug", level)
}

func TestEmptyYaml(t *testing.T) {
	file, err := os.CreateTemp(os.TempDir(), "milvus_ut_config_fs_*.yaml")
	require.NoError(t, err)

	filepath := file.Name()

	file.WriteString("#")
	file.Close()

	defer os.Remove(filepath)

	fs := NewFileSource(&FileInfo{
		Files:           []string{filepath},
		RefreshInterval: time.Hour,
	})

	_, err = fs.GetConfigurations()
	assert.NoError(t, err)

	fs.Close()
}
