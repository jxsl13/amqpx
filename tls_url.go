package amqpx

import (
	"net"
	"net/url"
	"strconv"
	"strings"
)

// NewTLSURL builds an AMQPS URL for the given TLS port (typically 5671).
// It takes the first optional vhost as a name, not a path. An omitted or
// empty name uses the default RabbitMQ virtual host ("/").
func NewTLSURL(hostname string, port int, username, password string, vhost ...string) string {
	if strings.HasPrefix(hostname, "[") && strings.HasSuffix(hostname, "]") {
		hostname = hostname[1 : len(hostname)-1]
	}

	name := "/"
	if len(vhost) > 0 && vhost[0] != "" {
		name = vhost[0]
	}
	u := url.URL{
		Scheme: "amqps",
		User:   url.UserPassword(username, password),
		Host:   net.JoinHostPort(hostname, strconv.Itoa(port)),
		Path:   "/" + name,
		// A RabbitMQ virtual host is a single URI path segment.
		RawPath: "/" + url.PathEscape(name),
	}
	return u.String()
}
