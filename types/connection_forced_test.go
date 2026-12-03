package types

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/jxsl13/amqpx/internal/testlogger"
	"github.com/jxsl13/amqpx/internal/testutils"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

func TestConnectionRecoversAfterBrokerForcedClose(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	name := testutils.RandIntWithPrefix(t.Name())
	conn, err := NewConnection(ctx, testutils.HealthyConnectURL, name,
		ConnectionWithLogger(testlogger.NewTestLogger(t)))
	require.NoError(t, err)
	defer func() { require.NoError(t, conn.Close()) }()

	original := conn.conn
	closed := original.NotifyClose(make(chan *amqp.Error, 1))

	// Close only this test's named connection, not the shared RabbitMQ broker.
	closeRabbitMQTestConnection(t, ctx, name)

	select {
	case err := <-closed:
		require.NotNil(t, err, "expected a broker close notification")
		require.True(t, err.Server)
		require.Equal(t, amqp.ConnectionForced, err.Code)
	case <-ctx.Done():
		t.Fatalf("waiting for broker close: %v", ctx.Err())
	}

	require.NoError(t, conn.Recover(ctx))
	require.NotSame(t, original, conn.conn)
	require.NoError(t, conn.Error())

	channel, err := conn.channel()
	require.NoError(t, err)
	require.NoError(t, channel.Close())
}

func closeRabbitMQTestConnection(t *testing.T, ctx context.Context, clientName string) {
	t.Helper()

	// The management API identifies a connection by its broker-assigned name,
	// so look up the name using the unique client-supplied connection name.
	const connectionsURL = "http://127.0.0.1:15672/api/connections"
	client := &http.Client{Timeout: 5 * time.Second}
	do := func(method, endpoint string) *http.Response {
		req, err := http.NewRequestWithContext(ctx, method, endpoint, nil)
		require.NoError(t, err)
		req.SetBasicAuth(testutils.Username, testutils.Password)
		res, err := client.Do(req)
		require.NoError(t, err)
		return res
	}

	find := func() string {
		res := do(http.MethodGet, connectionsURL)
		defer res.Body.Close()
		require.Equal(t, http.StatusOK, res.StatusCode)

		var connections []struct {
			Name             string `json:"name"`
			ClientProperties struct {
				ConnectionName string `json:"connection_name"`
			} `json:"client_properties"`
		}
		require.NoError(t, json.NewDecoder(res.Body).Decode(&connections))
		var brokerName string
		for _, conn := range connections {
			if conn.ClientProperties.ConnectionName == clientName {
				require.Empty(t, brokerName, "multiple connections named %q", clientName)
				require.NotEmpty(t, conn.Name)
				brokerName = conn.Name
			}
		}
		return brokerName
	}

	// The newly opened connection may not be visible in management immediately.
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		if name := find(); name != "" {
			res := do(http.MethodDelete, connectionsURL+"/"+url.PathEscape(name))
			defer res.Body.Close()
			require.Equal(t, http.StatusNoContent, res.StatusCode)
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("finding test connection %q in RabbitMQ management: %v", clientName, ctx.Err())
		case <-ticker.C:
		}
	}
}
