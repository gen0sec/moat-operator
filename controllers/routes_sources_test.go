package controllers

import (
	"testing"

	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func sourceIng(ns, name string) *networkingv1.Ingress {
	return &networkingv1.Ingress{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}}
}

func nameOf(o client.Object) string {
	if o == nil {
		return ""
	}
	return o.GetNamespace() + "/" + o.GetName()
}

func TestRouteSources_DoNotChangeTheFileOrItsHash(t *testing.T) {
	build := func(withSources bool) (*renderModel, string) {
		m := newRenderModel()
		a := annSettings{}
		if withSources {
			a.from = sourceIng("a", "one")
		}
		m.addRoute("a.example.com", "/", []backend{{addr: "10.0.0.1:80"}}, a, nil, nil)
		var from client.Object
		if withSources {
			from = sourceIng("a", "one")
		}
		m.addCert("a.example.com", "a-tls", "a", "a-tls", from)
		m.addPassthroughHost("p.example.com", "10.0.0.2:443")
		if withSources {
			m.noteHostSource("p.example.com", sourceIng("a", "pt"))
		}
		return m, renderUpstreamsV2(m)
	}
	with, withYAML := build(true)
	_, withoutYAML := build(false)
	if withYAML != withoutYAML {
		t.Fatalf("the routes file differs with sources:\n%s\n--- without ---\n%s", withYAML, withoutYAML)
	}
	cWith := routesCandidate{Upstreams: withYAML, Sources: with}
	cWithout := routesCandidate{Upstreams: withoutYAML}
	if cWith.hash() != cWithout.hash() {
		t.Fatalf("hash reads the sources")
	}
	if got := nameOf(with.routeFrom("a.example.com", "/")); got != "a/one" {
		t.Fatalf("route source = %q, want a/one", got)
	}
	if got := nameOf(with.routeFrom("a.example.com", "/none")); got != "" {
		t.Fatalf("a route that is not there has source %q", got)
	}
	var hosts []string
	for _, o := range with.hostSources("p.example.com") {
		hosts = append(hosts, nameOf(o))
	}
	if len(hosts) != 1 || hosts[0] != "a/pt" {
		t.Fatalf("passthrough host sources = %v, want [a/pt]", hosts)
	}
	hosts = nil
	for _, o := range with.hostSources("a.example.com") {
		hosts = append(hosts, nameOf(o))
	}
	if len(hosts) != 1 || hosts[0] != "a/one" {
		t.Fatalf("cert host sources = %v, want [a/one]", hosts)
	}
}
