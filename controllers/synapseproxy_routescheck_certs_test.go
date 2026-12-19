package controllers

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

const (
	testCertBytes = "CERT-BYTES-MUST-NOT-LEAVE"
	testKeyBytes  = "KEY-BYTES-MUST-NOT-LEAVE"
)

// tlsRoute adds an Ingress for host that terminates TLS with a certificate
// from a Secret in the proxy's namespace.
func (e *proxyEnv) tlsRoute(p *synapsev1alpha1.SynapseProxy, host string) {
	e.t.Helper()
	class := e.ns + "-class"
	var ic networkingv1.IngressClass
	if err := e.k8s.Get(e.ctx, client.ObjectKey{Name: class}, &ic); err != nil {
		e.create(classFor(class, p))
	}
	secret := strings.ReplaceAll(host, ".", "-") + "-tls"
	e.create(tlsSecret(e.ns, secret, testCertBytes, testKeyBytes))
	ing := routedIngress(strings.ReplaceAll(host, ".", "-"), &class, host)
	ing.Namespace = e.ns
	prefix := networkingv1.PathTypePrefix
	ing.Spec.Rules[0].HTTP.Paths[0].PathType = &prefix
	ing.Spec.TLS = []networkingv1.IngressTLS{{Hosts: []string{host}, SecretName: secret}}
	e.create(ing)
}

// liveCertNames are the file names of the proxy's certificates Secret, which
// is what the real pod sees under proxyCertsDir.
func (e *proxyEnv) liveCertNames(p *synapsev1alpha1.SynapseProxy) []string {
	e.t.Helper()
	var s corev1.Secret
	if !e.get(proxyCertsName(p).Name, &s) {
		e.t.Fatal("no certificates Secret")
	}
	names := make([]string, 0, len(s.Data))
	for k := range s.Data {
		names = append(names, k)
	}
	sort.Strings(names)
	return names
}

// certsMount finds the volume the check pod mounts at proxyCertsDir.
func certsMount(t *testing.T, job batchv1.Job) (corev1.Volume, corev1.VolumeMount) {
	t.Helper()
	var m *corev1.VolumeMount
	ctr := job.Spec.Template.Spec.Containers[0]
	for i := range ctr.VolumeMounts {
		if ctr.VolumeMounts[i].MountPath == proxyCertsDir {
			m = &ctr.VolumeMounts[i]
		}
	}
	if m == nil {
		t.Fatalf("the check pod mounts nothing at %s: %+v", proxyCertsDir, ctr.VolumeMounts)
	}
	for _, v := range job.Spec.Template.Spec.Volumes {
		if v.Name == m.Name {
			return v, *m
		}
	}
	t.Fatalf("the mount %q has no volume", m.Name)
	return corev1.Volume{}, *m
}

// On Synapse 0.8.11 the check refuses a tls.terminate.cert stem the
// certificates directory does not provide, so the check pod needs the file
// names the real pod has.
func TestRoutesCheck_TheCheckPodSeesTheCertificateNamesOfTheProxy(t *testing.T) {
	e := newProxyEnv(t)
	p := e.running(routesOptIn(synapsev1alpha1.ConfigCheckIfPossible))
	e.withRoutesChecker(real)
	e.tlsRoute(p, "shop.example.com")
	job := e.checkRoutes(p)

	want := e.liveCertNames(p)
	if !slices.Contains(want, "shop.example.com.crt") || !slices.Contains(want, "shop.example.com.key") {
		t.Fatalf("the certificates Secret holds %v", want)
	}
	vol, mount := certsMount(t, job)
	if len(want) == 0 || !mount.ReadOnly {
		t.Errorf("the certs mount is %+v, want a read-only mount of %d names", mount, len(want))
	}
	if vol.ConfigMap == nil || vol.Secret != nil {
		t.Fatalf("the certs volume is %+v, want the companion ConfigMap", vol.VolumeSource)
	}
	var got []string
	for _, it := range vol.ConfigMap.Items {
		got = append(got, it.Path)
	}
	sort.Strings(got)
	if !slices.Equal(got, want) {
		t.Errorf("the check pod's certs dir holds %v, want the Secret's keys %v", got, want)
	}

	var cm corev1.ConfigMap
	if !e.get(vol.ConfigMap.Name, &cm) {
		t.Fatal("no companion ConfigMap")
	}
	for _, it := range vol.ConfigMap.Items {
		v, ok := cm.Data[it.Key]
		if !ok || v != "" {
			t.Errorf("the stub for %s is %q (present %v), want an empty file", it.Path, v, ok)
		}
		if it.Key == UpstreamsKey {
			t.Errorf("the stub %s reads the routes file", it.Path)
		}
	}
}

// The check pod gets names and nothing else: no certificate and no key.
func TestRoutesCheck_NoCertificateBytesReachTheCheck(t *testing.T) {
	e := newProxyEnv(t)
	p := e.running(routesOptIn(synapsev1alpha1.ConfigCheckIfPossible))
	e.withRoutesChecker(real)
	e.tlsRoute(p, "shop.example.com")
	job := e.checkRoutes(p)

	var live corev1.Secret
	e.get(proxyCertsName(p).Name, &live)
	if string(live.Data["shop.example.com.crt"]) != testCertBytes {
		t.Fatalf("the test premise is wrong: the Secret holds %q", live.Data["shop.example.com.crt"])
	}
	var cms corev1.ConfigMapList
	if err := e.k8s.List(e.ctx, &cms, client.InNamespace(e.ns)); err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal([]any{job, cms.Items})
	// JSON escapes the newlines of a PEM, so the whole value is searched in
	// its escaped form and every line of it on its own.
	needles := map[string]bool{}
	for _, name := range []string{"shop.example.com.crt", "shop.example.com.key", defaultCertStem + ".crt", defaultCertStem + ".key"} {
		value := live.Data[name]
		if len(value) == 0 {
			t.Fatalf("the test premise is wrong: the Secret holds no %s", name)
		}
		esc, _ := json.Marshal(string(value))
		needles[strings.Trim(string(esc), `"`)] = true
		for _, line := range strings.Split(string(value), "\n") {
			if len(line) >= 16 && !strings.HasPrefix(line, "-----") {
				needles[line] = true
			}
		}
	}
	if !needles[strings.Trim(mustJSON(t, string(live.Data[defaultCertStem+".crt"])), `"`)] {
		t.Fatal("the escaped default certificate is not among the needles")
	}
	for needle := range needles {
		if strings.Contains(string(raw), needle) {
			t.Errorf("certificate material %q is in the check's objects", needle)
		}
	}
	for _, v := range job.Spec.Template.Spec.Volumes {
		if v.Secret != nil && v.Secret.SecretName == proxyCertsName(p).Name {
			t.Errorf("the certificates Secret itself is mounted: %+v", v)
		}
	}
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// oldRoutesHash is the hash of a candidate as it was computed before the
// certificate names were folded in.
func oldRoutesHash(c routesCandidate) string {
	d := c.data()
	names := make([]string, 0, len(d))
	for n := range d {
		names = append(names, n)
	}
	sort.Strings(names)
	h := sha256.New()
	for _, n := range names {
		fmt.Fprintf(h, "%d:%s\n%d:%s\n", len(n), n, len(d[n]), d[n])
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}

// A candidate with no certificate names keeps the key it always had, so a
// proxy with none does not check again.
func TestRoutesCheck_NoCertificateNamesLeaveTheKeyAsItWas(t *testing.T) {
	c := routesCandidate{Upstreams: "routes", Files: map[string]string{"ca-a.pem": "CA"}}
	if got, want := c.hash(), oldRoutesHash(c); got != want {
		t.Errorf("the hash of a candidate without names is %s, was %s", got, want)
	}
	c.CertNames = []string{"default.crt"}
	if c.hash() == oldRoutesHash(c) {
		t.Error("a name did not change the hash")
	}
}

// A certificate added or removed is a different check.
func TestRoutesCheck_TheCertificateNamesAreInTheKey(t *testing.T) {
	p := &synapsev1alpha1.SynapseProxy{}
	p.Name, p.Namespace = "edge", "ns"
	c := routesCandidate{Upstreams: "routes"}
	key := func(names ...string) string {
		cc := c
		cc.CertNames = names
		return routesCheckInput(p, "config", "", synapsev1alpha1.ConfigCheckIfPossible, cc).Key()
	}
	base := key("default.crt", "default.key")
	if base != key("default.crt", "default.key") {
		t.Error("the key is not stable")
	}
	if base == key("default.crt", "default.key", "a.crt", "a.key") {
		t.Error("an added certificate left the key as it was")
	}
	if base == key("default.crt") {
		t.Error("a removed certificate left the key as it was")
	}
	if key() == key("default.crt") {
		t.Error("the names are not in the key")
	}
}

// A certificate that appears checks the candidate again, with the new names.
func TestRoutesCheck_ANewCertificateIsANewJob(t *testing.T) {
	e := newProxyEnv(t)
	p := e.running(routesOptIn(synapsev1alpha1.ConfigCheckIfPossible))
	e.withRoutesChecker(real)
	e.route(p, "plain.example.com", nil)
	first := e.checkRoutes(p)
	e.ran(first, 0, "")
	e.renderRoutes(p)

	e.tlsRoute(p, "shop.example.com")
	second := e.checkRoutes(p)
	if second.Name == first.Name {
		t.Fatalf("no new check for a new certificate: %s", second.Name)
	}
	vol, _ := certsMount(t, second)
	var got []string
	for _, it := range vol.ConfigMap.Items {
		got = append(got, it.Path)
	}
	if !slices.Contains(got, "shop.example.com.crt") {
		t.Errorf("the new check does not know the new certificate: %v", got)
	}
}

// lagClient reads the certificates Secret as it was before this client wrote
// it, the way a cache that has not seen the write yet does.
type lagClient struct {
	client.Client
	name    string
	seen    *corev1.Secret
	written bool
}

func (c *lagClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	s, ok := obj.(*corev1.Secret)
	if !ok || key.Name != c.name {
		return c.Client.Get(ctx, key, obj, opts...)
	}
	if c.written && c.seen != nil {
		c.seen.DeepCopyInto(s)
		return nil
	}
	if err := c.Client.Get(ctx, key, obj, opts...); err != nil {
		return err
	}
	c.seen = s.DeepCopy()
	return nil
}

func (c *lagClient) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	err := c.Client.Update(ctx, obj, opts...)
	if _, ok := obj.(*corev1.Secret); ok && err == nil && obj.GetName() == c.name {
		c.written = true
	}
	return err
}

// The certificates the render has just written are the ones the check gets,
// however late a cached read of the Secret is.
func TestRoutesCheck_TheNamesComeFromTheRenderNotFromAStaleRead(t *testing.T) {
	e := newProxyEnv(t)
	p := e.running(routesOptIn(synapsev1alpha1.ConfigCheckIfPossible))
	e.withRoutesChecker(real)
	lag := &lagClient{Client: e.k8s, name: proxyCertsName(p).Name}
	e.routes.Client = lag
	e.tlsRoute(p, "shop.example.com")
	e.renderRoutes(p)
	if !lag.written {
		t.Fatal("the test premise is wrong: the render did not write the certificates Secret")
	}
	// Only the render that wrote the Secret reads it late.
	lag.written = false
	job := e.onlyRoutesJob()
	e.renderRoutes(p)
	vol, _ := certsMount(t, job)
	var got []string
	for _, it := range vol.ConfigMap.Items {
		got = append(got, it.Path)
	}
	sort.Strings(got)
	if want := e.liveCertNames(p); !slices.Equal(got, want) {
		t.Errorf("the check pod's certs dir holds %v, want the names the render wrote %v", got, want)
	}
}

// tlsRouteWithoutCert routes host over TLS with a certificate Secret that is
// not there yet.
func (e *proxyEnv) tlsRouteWithoutCert(p *synapsev1alpha1.SynapseProxy, host string) string {
	e.t.Helper()
	class := e.ns + "-class"
	e.create(classFor(class, p))
	secret := strings.ReplaceAll(host, ".", "-") + "-tls"
	ing := routedIngress(strings.ReplaceAll(host, ".", "-"), &class, host)
	ing.Namespace = e.ns
	prefix := networkingv1.PathTypePrefix
	ing.Spec.Rules[0].HTTP.Paths[0].PathType = &prefix
	ing.Spec.TLS = []networkingv1.IngressTLS{{Hosts: []string{host}, SecretName: secret}}
	e.create(ing)
	return secret
}

// A verdict is about routes that run. A certificate that comes or goes does
// not take it away: the routes are checked again and the verdict is replaced
// when the check returns.
func TestRoutesCheck_ACertificateChangeKeepsTheVerdictOfUnchangedRoutes(t *testing.T) {
	e := newProxyEnv(t)
	p := e.running(routesOptIn(synapsev1alpha1.ConfigCheckIfPossible))
	e.withRoutesChecker(real)
	secret := e.tlsRouteWithoutCert(p, "shop.example.com")
	job1 := e.checkRoutes(p)
	e.ran(job1, 0, "")
	e.renderRoutes(p)
	e.reloaded(p)
	first := p.Status.RoutesCheck
	if first == nil || first.Result != synapsev1alpha1.ConfigCheckPassed {
		t.Fatalf("the test premise is wrong: status.routesCheck is %+v", first)
	}
	routes := e.routesFile(p)

	e.create(tlsSecret(e.ns, secret, testCertBytes, testKeyBytes))
	e.renderRoutes(p)
	e.reloaded(p)
	if got := e.routesFile(p); got != routes {
		t.Fatalf("the test premise is wrong: the routes changed:\n%s", got)
	}
	if rc := p.Status.RoutesCheck; rc == nil || rc.Result != synapsev1alpha1.ConfigCheckPassed {
		t.Fatalf("the verdict of unchanged routes went while the new certificate is checked: %+v", rc)
	}
	second := e.onlyRoutesJob()
	if second.Name == job1.Name {
		t.Fatalf("the routes were not checked against the new certificate: %s", second.Name)
	}
	e.renderRoutes(p)
	e.ran(second, 0, "")
	e.renderRoutes(p)
	e.reloaded(p)
	rc := p.Status.RoutesCheck
	if rc == nil || rc.Result != synapsev1alpha1.ConfigCheckPassed || rc.Hash == first.Hash {
		t.Errorf("the verdict is not about the new certificates: %+v, was %+v", rc, first)
	}
}

// A verdict recorded before the names were part of the key is kept too.
func TestRoutesCheck_AVerdictFromBeforeTheNamesIsKept(t *testing.T) {
	e := newProxyEnv(t)
	p := e.running(routesOptIn(synapsev1alpha1.ConfigCheckIfPossible))
	e.withRoutesChecker(real)
	e.route(p, "plain.example.com", nil)
	job := e.checkRoutes(p)
	e.ran(job, 0, "")
	e.renderRoutes(p)
	e.reloaded(p)

	var cm corev1.ConfigMap
	e.get(proxyUpstreamsName(p).Name, &cm)
	old := routesCheckInput(p, configSecretName(e.deployment()), "", synapsev1alpha1.ConfigCheckIfPossible,
		routesCandidate{Upstreams: cm.Data[UpstreamsKey]}).Key()
	if p.Status.RoutesCheck == nil || p.Status.RoutesCheck.Hash == old {
		t.Fatalf("the test premise is wrong: %+v", p.Status.RoutesCheck)
	}
	before := p.DeepCopy()
	p.Status.RoutesCheck = &synapsev1alpha1.RoutesCheckStatus{Hash: old, Result: synapsev1alpha1.ConfigCheckPassed}
	if err := e.k8s.Status().Patch(e.ctx, p, client.MergeFrom(before)); err != nil {
		t.Fatal(err)
	}

	e.renderRoutes(p)
	e.reloaded(p)
	if rc := p.Status.RoutesCheck; rc == nil || rc.Result != synapsev1alpha1.ConfigCheckPassed {
		t.Errorf("the upgrade dropped the verdict of the live routes: %+v", rc)
	}
}
