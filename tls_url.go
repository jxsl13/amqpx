package amqpx

import (
	"net"
	"net/url"
	"strconv"
	"strings"
)

// NewTLSURL builds an AMQPS URL for the given TLS port (typically 5671).
// Like NewURL, it uses only the first optional vhost and accepts a leading
// slash as the path separator. An omitted or empty vhost uses the default vhost.
func NewTLSURL(hostname string, port int, username, password string, vhost ...string) string {
	if strings.HasPrefix(hostname, "[") && strings.HasSuffix(hostname, "]") {
		hostname = hostname[1 : len(hostname)-1]
	}

	u := url.URL{
		Scheme: "amqps",
		User:   url.UserPassword(username, password),
		Host:   net.JoinHostPort(hostname, strconv.Itoa(port)),
		Path:   "/",
	}
	if len(vhost) > 0 {
		name := strings.TrimPrefix(vhost[0], "/")
		u.Path += name
		// A RabbitMQ virtual host is a single URI path segment.
		u.RawPath = "/" + url.PathEscape(name)
	}
	return u.String()
}
