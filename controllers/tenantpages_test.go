package controllers

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func tenantCM(data map[string]string) *corev1.ConfigMap {
	return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "shop", Name: "pages"}, Data: data}
}

func TestTenantPageID_IsTheFirst16HexOfTheSHA256OfNamespaceAndName(t *testing.T) {
	sum := sha256.Sum256([]byte("shop/pages"))
	if got, want := tenantPageID("shop", "pages"), hex.EncodeToString(sum[:])[:16]; got != want {
		t.Errorf("tenantPageID = %q, want %q", got, want)
	}
}

func TestResolveTenantPages_ReadsTheFixedKeys(t *testing.T) {
	ts, unknown, reason, message := resolveTenantPages(tenantCM(map[string]string{
		"block.html": "<p>blocked</p>", "block.txt": "blocked", "rate_limited.json": `{"e":1}`,
	}))
	if reason != "" || len(unknown) != 0 || ts == nil {
		t.Fatalf("reason=%q message=%q unknown=%v ts=%v", reason, message, unknown, ts)
	}
	id := tenantPageID("shop", "pages")
	if ts.ID != id || len(ts.Set.Sets) != 1 || ts.Set.Sets[0].Name != id || len(ts.Set.Pages) != 0 {
		t.Fatalf("set = %+v", ts.Set)
	}
	pages := ts.Set.Sets[0].Pages
	if len(pages) != 2 || pages[0].Name != "block" || pages[1].Name != "rate_limited" {
		t.Fatalf("pages = %+v", pages)
	}
	if want := "page.tenant." + id + ".block.html"; pages[0].HTML != want || string(ts.Set.Files[want]) != "<p>blocked</p>" {
		t.Errorf("block html = %q, files %v", pages[0].HTML, ts.Set.Files)
	}
	if pages[0].Text != "page.tenant."+id+".block.txt" || pages[1].JSON != "page.tenant."+id+".rate_limited.json" {
		t.Errorf("pages = %+v", pages)
	}
	if ts.Hash == "" || ts.Hash != ts.Set.Hash() {
		t.Errorf("hash = %q", ts.Hash)
	}
}

func TestResolveTenantPages_ListsUnknownKeysAndIgnoresThem(t *testing.T) {
	ts, unknown, reason, _ := resolveTenantPages(tenantCM(map[string]string{
		"block.html": "x", "readme.md": "y", "block.css": "z", "Block.html": "w",
	}))
	if reason != "" || ts == nil {
		t.Fatalf("reason = %q", reason)
	}
	if got, want := strings.Join(unknown, ","), "Block.html,block.css,readme.md"; got != want {
		t.Errorf("unknown = %q, want %q", got, want)
	}
	if len(ts.Set.Files) != 1 {
		t.Errorf("files = %v", ts.Set.Files)
	}
}

func TestResolveTenantPages_Problems(t *testing.T) {
	big := strings.Repeat("a", tenantPagesLimit+1)
	half := strings.Repeat("a", tenantPagesLimit/2+1)
	cases := map[string]struct {
		cm     *corev1.ConfigMap
		reason string
		want   string
	}{
		"no known key":     {tenantCM(map[string]string{"readme.md": "x"}), ReasonResponsePagesKeyNotFound, "no page key"},
		"no data":          {tenantCM(nil), ReasonResponsePagesKeyNotFound, "no page key"},
		"binaryData only":  {&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "shop", Name: "pages"}, BinaryData: map[string][]byte{"block.html": []byte("x")}}, ReasonResponsePagesKeyNotFound, "binaryData"},
		"one file too big": {tenantCM(map[string]string{"block.html": big}), ReasonResponsePagesTooLarge, "64 KiB"},
		"the set too big":  {tenantCM(map[string]string{"block.html": half, "deny.html": half}), ReasonResponsePagesTooLarge, "64 KiB"},
		"not UTF-8":        {tenantCM(map[string]string{"block.html": "\xff\xfe"}), ReasonResponsePagesInvalid, "UTF-8"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			ts, _, reason, message := resolveTenantPages(tc.cm)
			if ts != nil || reason != tc.reason || !strings.Contains(message, tc.want) {
				t.Errorf("ts=%v reason=%q message=%q, want %s containing %q", ts, reason, message, tc.reason, tc.want)
			}
			if tc.reason == ReasonResponsePagesTooLarge && !strings.Contains(message, "shop/pages") {
				t.Errorf("message %q does not name the tenant ConfigMap", message)
			}
		})
	}
}

func TestResolveTenantPages_ExactlyTheCapIsAccepted(t *testing.T) {
	ts, _, reason, message := resolveTenantPages(tenantCM(map[string]string{"block.html": strings.Repeat("a", tenantPagesLimit)}))
	if ts == nil || reason != "" {
		t.Errorf("reason=%q message=%q", reason, message)
	}
}

func TestTenantLedger_RoundTrips(t *testing.T) {
	e := newProxyEnv(t)
	p := e.running()
	if _, found, err := readTenantLedger(e.ctx, e.k8s, p); err != nil || found {
		t.Fatalf("empty: found=%v err=%v", found, err)
	}
	want := tenantLedger{
		"shop/pages": {Hash: "h1", Key: "k1", Result: "Passed"},
		"shop/other": {Hash: "h2", Key: "k2", Result: "NotRun", NotRunAt: "2026-01-02T03:04:05Z"},
		"shop/new":   {Hash: "h3"},
	}
	if err := writeTenantLedger(e.ctx, e.k8s, p, want); err != nil {
		t.Fatal(err)
	}
	var cm corev1.ConfigMap
	if !e.get("edge-tenant-pages", &cm) {
		t.Fatal("no ledger ConfigMap")
	}
	if !metav1.IsControlledBy(&cm, p) {
		t.Errorf("the ledger is not controlled by the proxy: %v", cm.OwnerReferences)
	}
	if len(cm.Data) != 1 || cm.Data[responsePagesIndexKey] == "" {
		t.Errorf("data = %v", cm.Data)
	}
	got, found, err := readTenantLedger(e.ctx, e.k8s, p)
	if err != nil || !found || len(got) != len(want) {
		t.Fatalf("got=%v found=%v err=%v", got, found, err)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s = %+v, want %+v", k, got[k], v)
		}
	}
}

func TestTenantLedger_AnEmptyOneIsNotCreatedAndRemovesTheOld(t *testing.T) {
	e := newProxyEnv(t)
	p := e.running()
	if err := writeTenantLedger(e.ctx, e.k8s, p, tenantLedger{}); err != nil {
		t.Fatal(err)
	}
	var cm corev1.ConfigMap
	if e.get("edge-tenant-pages", &cm) {
		t.Fatal("an empty ledger was created")
	}
	if err := writeTenantLedger(e.ctx, e.k8s, p, tenantLedger{"a/b": {Hash: "h"}}); err != nil {
		t.Fatal(err)
	}
	if err := writeTenantLedger(e.ctx, e.k8s, p, tenantLedger{}); err != nil {
		t.Fatal(err)
	}
	if e.get("edge-tenant-pages", &cm) {
		t.Error("the ledger stayed after it was emptied")
	}
}
