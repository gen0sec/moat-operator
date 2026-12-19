package controllers

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestTenantSet_CarriesTheCreationTimeOfItsConfigMap(t *testing.T) {
	created := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	cm := tenantCM(map[string]string{"block.html": "<p>b</p>"})
	cm.CreationTimestamp = metav1.NewTime(created)
	ts, _, reason, _ := resolveTenantPages(cm)
	if reason != "" || ts == nil {
		t.Fatalf("resolve: %q", reason)
	}
	if !ts.Created.Equal(created) {
		t.Fatalf("tenantSet.Created = %v, want %v", ts.Created, created)
	}
	m := newRenderModel()
	(&tenantStep{}).admit(m, ts, []string{"a.example.com"}, tenantEntry{Hash: ts.Hash, Result: tenantPassed})
	if len(m.tenantPassed) != 1 || !m.tenantPassed[0].Created.Equal(created) {
		t.Fatalf("passed sets = %+v, want Created %v", m.tenantPassed, created)
	}
}

func TestTenantClaim_RecordsTheObjectThatChoseTheSet(t *testing.T) {
	m := newRenderModel()
	m.addRoute("a.example.com", "/", []backend{{addr: "10.0.0.1:80"}}, annSettings{}, nil, nil)
	r := &IngressReconciler{TenantPages: func(context.Context, *renderModel) error { return nil }}
	ing := ingressIn("shop", "web", "a.example.com", "/")
	r.claimTenantPages(m, ing, "a.example.com", annSettings{tenantPages: "pages"})
	c, ok := m.hostTenantPages["a.example.com"]
	if !ok || c.obj == nil || c.obj.GetName() != "web" || c.obj.GetNamespace() != "shop" {
		t.Fatalf("claim = %+v", c)
	}
}
