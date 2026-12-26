// Package mqtttest starts a Mosquitto broker for integration tests, from the image that the local environment runs,
// with the users and access control list of platform-infrastructure/mosquitto.
package mqtttest

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/paho"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// image matches the mosquitto service of platform-infrastructure/compose.yaml.
const image = "eclipse-mosquitto:2.0.23"

// Users of the broker.
const (
	IngestUser        = "telemetry-ingest"
	IngestPassword    = "ingest-test"
	SimulatorUser     = "fleet-simulator"
	SimulatorPassword = "simulator-test"
)

// config, acl, and start mirror platform-infrastructure/mosquitto/config.
const (
	config = `persistence true
persistence_location /mosquitto/data/
autosave_interval 10
listener 1883
protocol mqtt
allow_anonymous false
password_file /mosquitto/data/passwd
acl_file /mosquitto/config/acl
log_dest stdout
`
	acl = `user telemetry-ingest
topic read veritrace/v1/devices/+/telemetry
topic read $SYS/#

user fleet-simulator
topic write veritrace/v1/devices/+/telemetry

pattern write veritrace/v1/devices/%u/telemetry
`
	start = `set -eu
passwd_file=/mosquitto/data/passwd
touch "$passwd_file"
chmod 0700 "$passwd_file"
mosquitto_passwd -b "$passwd_file" ` + IngestUser + ` ` + IngestPassword + `
mosquitto_passwd -b "$passwd_file" ` + SimulatorUser + ` ` + SimulatorPassword + `
chown mosquitto:mosquitto "$passwd_file"
exec /docker-entrypoint.sh /usr/sbin/mosquitto -c /mosquitto/config/mosquitto.conf
`
)

// Broker is a running broker.
type Broker struct {
	// URL is its address, which stays the same across restarts.
	URL string
	ctr *testcontainers.DockerContainer
}

// Restart stops the broker, which saves its sessions as it exits, and starts it again.
func (b *Broker) Restart(t *testing.T) {
	t.Helper()
	timeout := 10 * time.Second
	if err := b.ctr.Stop(t.Context(), &timeout); err != nil {
		t.Fatalf("stop Mosquitto: %v", err)
	}
	if err := b.ctr.Start(t.Context()); err != nil {
		t.Fatalf("start Mosquitto again: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	for {
		client, err := connect(ctx, b.URL, SimulatorUser, SimulatorPassword)
		if err == nil {
			_ = client.Disconnect(&paho.Disconnect{ReasonCode: 0})
			return
		}
		if ctx.Err() != nil {
			t.Fatalf("Mosquitto does not accept connections after its restart: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// Start launches the broker and returns its URL. The broker is removed when the test finishes.
func Start(t *testing.T) string {
	t.Helper()
	return StartBroker(t).URL
}

// StartBroker launches a broker that the test can restart. The broker is removed when the test finishes.
func StartBroker(t *testing.T) *Broker {
	t.Helper()
	ctx := t.Context()
	// Docker gives a container another random host port when it starts again, so the port is chosen here.
	port := freePort(t)
	file := func(content, path string) testcontainers.ContainerFile {
		return testcontainers.ContainerFile{Reader: strings.NewReader(content), ContainerFilePath: path, FileMode: 0o644}
	}
	ctr, err := testcontainers.Run(ctx, image,
		testcontainers.WithExposedPorts("1883/tcp"),
		testcontainers.WithHostConfigModifier(func(c *container.HostConfig) {
			c.PortBindings = network.PortMap{network.MustParsePort("1883/tcp"): {{
				HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: port,
			}}}
		}),
		testcontainers.WithFiles(
			file(config, "/mosquitto/config/mosquitto.conf"),
			file(acl, "/mosquitto/config/acl"),
			file(start, "/mosquitto/config/start.sh"),
		),
		testcontainers.WithEntrypoint("/bin/sh", "/mosquitto/config/start.sh"),
		testcontainers.WithWaitStrategy(wait.ForLog("running").WithStartupTimeout(30*time.Second)),
	)
	testcontainers.CleanupContainer(t, ctr)
	if err != nil {
		t.Fatalf("start Mosquitto: %v", err)
	}
	return &Broker{URL: "mqtt://127.0.0.1:" + port, ctr: ctr}
}

// freePort returns a TCP port that nothing listens on.
func freePort(t *testing.T) string {
	t.Helper()
	l, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("find a free port: %v", err)
	}
	defer func() { _ = l.Close() }()
	_, port, err := net.SplitHostPort(l.Addr().String())
	if err != nil {
		t.Fatalf("find a free port: %v", err)
	}
	return port
}

// Publish publishes payloads to a topic with QoS 1 as the given user, and waits for the broker to acknowledge each.
func Publish(t *testing.T, brokerURL, user, password, topic string, payloads ...[]byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	client, err := connect(ctx, brokerURL, user, password)
	if err != nil {
		t.Fatalf("connect as %s: %v", user, err)
	}
	defer func() { _ = client.Disconnect(&paho.Disconnect{ReasonCode: 0}) }()
	for _, payload := range payloads {
		resp, err := client.Publish(ctx, &paho.Publish{Topic: topic, QoS: 1, Payload: payload})
		if err != nil {
			t.Fatalf("publish to %s: %v", topic, err)
		}
		if resp.ReasonCode >= 0x80 {
			t.Fatalf("publish to %s refused with reason code %#x", topic, resp.ReasonCode)
		}
	}
}

// connect opens an MQTT connection as a user.
func connect(ctx context.Context, brokerURL, user, password string) (*paho.Client, error) {
	u, err := url.Parse(brokerURL)
	if err != nil {
		return nil, fmt.Errorf("parse broker URL: %w", err)
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", u.Host)
	if err != nil {
		return nil, fmt.Errorf("dial broker: %w", err)
	}
	client := paho.NewClient(paho.ClientConfig{Conn: conn})
	if _, err := client.Connect(ctx, &paho.Connect{
		ClientID: "mqtttest-" + user, KeepAlive: 30, CleanStart: true,
		Username: user, UsernameFlag: true, Password: []byte(password), PasswordFlag: true,
	}); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return client, nil
}
