package controllers

import (
	"encoding/json"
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
	for _, bytes := range [][]byte{live.Data["shop.example.com.crt"], live.Data["shop.example.com.key"], live.Data[defaultCertStem+".crt"], live.Data[defaultCertStem+".key"]} {
		if len(bytes) > 0 && strings.Contains(string(raw), string(bytes)) {
			t.Errorf("certificate material %q is in the check's objects", bytes)
		}
	}
	for _, v := range job.Spec.Template.Spec.Volumes {
		if v.Secret != nil && v.Secret.SecretName == proxyCertsName(p).Name {
			t.Errorf("the certificates Secret itself is mounted: %+v", v)
		}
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
