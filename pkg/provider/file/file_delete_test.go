package file

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/traefik/traefik/v2/pkg/config/dynamic"
	"github.com/traefik/traefik/v2/pkg/safe"
)

func TestProvider_WatchDelete(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "traefik-file-provider-test")
	require.NoError(t, err)
	defer os.RemoveAll(tempDir)

	p := &Provider{
		Directory: tempDir,
		Watch:     true,
	}

	configurationChan := make(chan dynamic.Message, 10)
	pool := safe.NewPool(context.Background())
	defer pool.Stop()

	err = p.Provide(configurationChan, pool)
	require.NoError(t, err)

	// Wait for initial empty configuration
	select {
	case msg := <-configurationChan:
		assert.Equal(t, "file", msg.ProviderName)
		assert.Empty(t, msg.Configuration.HTTP.Routers)
	case <-time.After(1 * time.Second):
		t.Fatal("Timeout waiting for initial configuration")
	}

	// Create a configuration file
	filePath := filepath.Join(tempDir, "test.yml")
	content := `
http:
  routers:
    test-router:
      rule: "Host(`test.local`)"
      service: test-service
`
	err = os.WriteFile(filePath, []byte(content), 0666)
	require.NoError(t, err)

	// Wait for configuration update
	select {
	case msg := <-configurationChan:
		assert.Equal(t, "file", msg.ProviderName)
		require.NotNil(t, msg.Configuration.HTTP)
		assert.Contains(t, msg.Configuration.HTTP.Routers, "test-router")
	case <-time.After(2 * time.Second):
		t.Fatal("Timeout waiting for configuration update after file creation")
	}

	// Delete the configuration file
	err = os.Remove(filePath)
	require.NoError(t, err)

	// Wait for configuration update (should be empty now)
	select {
	case msg := <-configurationChan:
		assert.Equal(t, "file", msg.ProviderName)
		if msg.Configuration.HTTP != nil {
			assert.NotContains(t, msg.Configuration.HTTP.Routers, "test-router")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Timeout waiting for configuration update after file deletion")
	}
}
