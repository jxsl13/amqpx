package amqpx

import (
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
)

func TestNewTLSURL(t *testing.T) {
	tests := []struct {
		name, host, user, pass string
		port                   int
		vhosts                 []string
		wantURL, wantVhost     string
	}{
		{
			name: "default vhost", host: "rabbit.example", port: 5671,
			user: "guest", pass: "guest",
			wantURL: "amqps://guest:guest@rabbit.example:5671/%2F", wantVhost: "/",
		},
		{
			name: "empty vhost", host: "rabbit.example", port: 15671,
			user: "guest", pass: "guest", vhosts: []string{""},
			wantURL: "amqps://guest:guest@rabbit.example:15671/%2F", wantVhost: "/",
		},
		{
			name: "explicit default vhost", host: "rabbit.example", port: 5671,
			user: "guest", pass: "guest", vhosts: []string{"/"},
			wantURL: "amqps://guest:guest@rabbit.example:5671/%2F", wantVhost: "/",
		},
		{
			name: "escaped credentials and vhost", host: "::1", port: 15671,
			user: "ops:@", pass: "p@ss/?# %", vhosts: []string{"/sales/eu?#%", "ignored"},
			wantURL:   "amqps://ops%3A%40:p%40ss%2F%3F%23%20%25@[::1]:15671/%2Fsales%2Feu%3F%23%25",
			wantVhost: "/sales/eu?#%",
		},
		{
			name: "bracketed IPv6", host: "[::1]", port: 5671,
			user: "guest", pass: "guest", vhosts: []string{"team"},
			wantURL: "amqps://guest:guest@[::1]:5671/team", wantVhost: "team",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := NewTLSURL(tt.host, tt.port, tt.user, tt.pass, tt.vhosts...)
			if got != tt.wantURL {
				t.Fatalf("NewTLSURL() = %q, want %q", got, tt.wantURL)
			}
			uri, err := amqp.ParseURI(got)
			if err != nil {
				t.Fatalf("ParseURI() failed: %v", err)
			}
			host := tt.host
			if host == "[::1]" {
				host = "::1"
			}
			if uri.Scheme != "amqps" || uri.Host != host || uri.Port != tt.port ||
				uri.Username != tt.user || uri.Password != tt.pass || uri.Vhost != tt.wantVhost {
				t.Fatalf("unexpected parsed URI: %+v", uri)
			}
		})
	}
}
