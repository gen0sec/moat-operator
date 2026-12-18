package controllers

import (
	"reflect"
	"testing"
)

func TestChangedRouteParts(t *testing.T) {
	const base = `version: 2
timeouts:
  read: 120
hosts:
  "a.example.com":
    tls:
      terminate: {}
    paths:
      "/":
        upstream: "10.0.0.1:80"
      "/x":
        upstream: "10.0.0.2:80"
  "b.example.com":
    tls:
      terminate: {}
    paths:
      "/":
        upstream: "10.0.0.3:80"
`
	cases := []struct {
		name      string
		want      string
		routes    []routePart
		hosts     []string
		proxyWide bool
	}{
		{name: "nothing changed", want: base},
		{
			name: "one path changed",
			want: `version: 2
timeouts:
  read: 120
hosts:
  "a.example.com":
    tls:
      terminate: {}
    paths:
      "/":
        upstream: "10.0.0.9:80"
      "/x":
        upstream: "10.0.0.2:80"
  "b.example.com":
    tls:
      terminate: {}
    paths:
      "/":
        upstream: "10.0.0.3:80"
`,
			routes: []routePart{{"a.example.com", "/"}},
		},
		{
			name: "a path added",
			want: base + `      "/new":
        upstream: "10.0.0.4:80"
`,
			routes: []routePart{{"b.example.com", "/new"}},
		},
		{
			name: "a host key changed",
			want: `version: 2
timeouts:
  read: 120
hosts:
  "a.example.com":
    tls:
      terminate:
        cert: "c"
    paths:
      "/":
        upstream: "10.0.0.1:80"
      "/x":
        upstream: "10.0.0.2:80"
  "b.example.com":
    tls:
      terminate: {}
    paths:
      "/":
        upstream: "10.0.0.3:80"
`,
			hosts: []string{"a.example.com"},
		},
		{
			name: "a host added brings its host keys and its paths",
			want: base + `  "c.example.com":
    tls:
      terminate: {}
    paths:
      "/":
        upstream: "10.0.0.5:80"
`,
			hosts:  []string{"c.example.com"},
			routes: []routePart{{"c.example.com", "/"}},
		},
		{
			name: "a path removed is not attributable",
			want: `version: 2
timeouts:
  read: 120
hosts:
  "a.example.com":
    tls:
      terminate: {}
    paths:
      "/":
        upstream: "10.0.0.1:80"
  "b.example.com":
    tls:
      terminate: {}
    paths:
      "/":
        upstream: "10.0.0.3:80"
`,
		},
		{
			name:      "a top-level key changed is proxy-wide",
			want:      "version: 2\ntimeouts:\n  read: 30\n" + base[len("version: 2\ntimeouts:\n  read: 120\n"):],
			proxyWide: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := changedRouteParts(base, tc.want)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got.routes, tc.routes) {
				t.Errorf("routes = %v, want %v", got.routes, tc.routes)
			}
			if !reflect.DeepEqual(got.hosts, tc.hosts) {
				t.Errorf("hosts = %v, want %v", got.hosts, tc.hosts)
			}
			if got.proxyWide != tc.proxyWide {
				t.Errorf("proxyWide = %v, want %v", got.proxyWide, tc.proxyWide)
			}
		})
	}
}

func TestChangedRouteParts_UnreadableIsAnError(t *testing.T) {
	if _, err := changedRouteParts("version: 2\nhosts: [", "version: 2\n"); err == nil {
		t.Error("an unreadable live file gave no error")
	}
	if _, err := changedRouteParts("version: 2\n", "hosts: [x\n"); err == nil {
		t.Error("an unreadable candidate gave no error")
	}
}
