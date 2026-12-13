package controllers

import (
	"context"
	"crypto/sha256"
	"fmt"
	"maps"
	"sort"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// routesCandidate is what a render is about to write to the routes
// ConfigMap.
type routesCandidate struct {
	// Upstreams is the routes file.
	Upstreams string
	// Files are the CA bundles and response pages that go with it.
	Files map[string]string
	// Sticky says a route turns sticky sessions on.
	Sticky bool
}

func (c routesCandidate) data() map[string]string {
	d := map[string]string{UpstreamsKey: c.Upstreams}
	maps.Copy(d, c.Files)
	return d
}

// hash is what a verdict on the candidate is valid for, besides the image.
func (c routesCandidate) hash() string {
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

// operatorWrites says the key is one the routes render writes to the
// routes ConfigMap, as opposed to one somebody else keeps there.
func operatorWrites(key string) bool {
	return key == UpstreamsKey || caFileRE.MatchString(key) || strings.HasPrefix(key, pageKeyPrefix)
}

// sameRoutes says the ConfigMap already holds the candidate.
func sameRoutes(live, want map[string]string) bool {
	for k, v := range live {
		if w, ok := want[k]; operatorWrites(k) && (!ok || w != v) {
			return false
		}
	}
	for k, v := range want {
		if l, ok := live[k]; !ok || l != v {
			return false
		}
	}
	return true
}

// routesCheckInput is what checks a candidate routes file: the proxy's
// running configuration with the candidate as its routes file.
func routesCheckInput(p *synapsev1alpha1.SynapseProxy, secretName, apiKey string, policy synapsev1alpha1.ConfigCheckPolicy, c routesCandidate) checkInput {
	in := proxyCheckInput(p, secretName, "", apiKey, policy, nil)
	in.Part = proxyPartRoutesCheck
	in.ConfigHash = c.hash()
	in.RetryNotRun = true
	data := c.data()
	in.Companion = func(m metav1.ObjectMeta) client.Object {
		return &corev1.ConfigMap{ObjectMeta: m, Data: maps.Clone(data)}
	}
	if c.Sticky {
		in.Volumes = append(in.Volumes, corev1.Volume{Name: "sticky-key", VolumeSource: corev1.VolumeSource{
			Secret: &corev1.SecretVolumeSource{SecretName: proxyStickyKeyName(p)},
		}})
		in.Mounts = append(in.Mounts, corev1.VolumeMount{Name: "sticky-key", MountPath: proxyStickyDir, ReadOnly: true})
	}
	return in
}

// routesGate holds a routes file back until Synapse accepts it. It is one
// render's: the outcome is what that render left to record.
type routesGate struct {
	client   client.Client
	checker  Checker
	recorder record.EventRecorder
	proxy    *synapsev1alpha1.SynapseProxy
	policy   synapsev1alpha1.ConfigCheckPolicy

	// Held says the candidate was not written.
	Held bool
	// Requeue is when to look at a held candidate again.
	Requeue time.Duration
	// Status is a verdict reached in this render, to be recorded.
	Status *synapsev1alpha1.RoutesCheckStatus
	// Unchanged says the candidate is what the ConfigMap already holds.
	Unchanged bool
}

func (g *routesGate) warn(reason, format string, args ...any) {
	if g.recorder != nil {
		g.recorder.Eventf(g.proxy, corev1.EventTypeWarning, reason, format, args...)
	}
}

// unchecked lets the candidate through: there is no configuration of the
// proxy to check it with, and the proxy waits for its routes.
func (g *routesGate) unchecked(why string) (bool, error) {
	g.warn("RoutesNotChecked", "the routes were applied without a check: %s", why)
	return false, nil
}

// Check says whether the candidate is held back.
func (g *routesGate) Check(ctx context.Context, c routesCandidate) (bool, error) {
	p := g.proxy
	var live corev1.ConfigMap
	switch err := g.client.Get(ctx, proxyUpstreamsName(p), &live); {
	case apierrors.IsNotFound(err):
		return g.unchecked("there are no routes yet to replace")
	case err != nil:
		return false, err
	case sameRoutes(live.Data, c.data()):
		g.Unchanged = true
		return false, nil
	}

	var deploy appsv1.Deployment
	switch err := g.client.Get(ctx, client.ObjectKeyFromObject(p), &deploy); {
	case apierrors.IsNotFound(err):
		return g.unchecked("the proxy has no configuration yet")
	case err != nil:
		return false, err
	}
	secretName := ""
	for _, v := range deploy.Spec.Template.Spec.Volumes {
		if v.Name == "config" && v.Secret != nil {
			secretName = v.Secret.SecretName
		}
	}
	mounted := []string{secretName}
	if c.Sticky {
		mounted = append(mounted, proxyStickyKeyName(p))
	}
	for _, name := range mounted {
		var s corev1.Secret
		err := g.client.Get(ctx, client.ObjectKey{Namespace: p.Namespace, Name: name}, &s)
		if name == "" || apierrors.IsNotFound(err) {
			return g.unchecked("the Secret the check mounts does not exist yet")
		}
		if err != nil {
			return false, err
		}
	}

	var ref *synapsev1alpha1.SecretKeyReference
	if p.Spec.Platform != nil {
		ref = p.Spec.Platform.APIKeySecretRef
	}
	apiKey, _, msg, err := resolveAPIKey(ctx, g.client, p.Namespace, ref)
	if err != nil {
		return false, err
	}
	if msg != "" {
		return g.unchecked(msg)
	}
	var (
		prior *synapsev1alpha1.ConfigCheckStatus
		valid *metav1.Condition
	)
	if rc := p.Status.RoutesCheck; rc != nil {
		prior = &synapsev1alpha1.ConfigCheckStatus{Hash: rc.Hash, Result: rc.Result}
		valid = &metav1.Condition{Reason: ReasonCheckConfigFailed, Message: rc.Message}
	}
	d, err := decideCheck(ctx, g.checker, routesCheckInput(p, secretName, apiKey, g.policy, c), prior, valid)
	if err != nil {
		return false, err
	}
	if d.Record && d.Status != nil {
		g.Status = &synapsev1alpha1.RoutesCheckStatus{Hash: d.Status.Hash, Result: d.Status.Result}
		switch d.Status.Result {
		case synapsev1alpha1.ConfigCheckFailed:
			g.Status.Message = d.Message
			g.warn(ReasonCheckConfigFailed, "the routes were held back: %s", d.Message)
		case synapsev1alpha1.ConfigCheckNotRun:
			g.Status.Message = d.Event
		}
	}
	if d.Event != "" {
		g.warn(ReasonCheckConfigNotRun, "%s", d.Event)
	}
	if d.Held {
		g.Held, g.Requeue = true, d.Requeue
	}
	return d.Held, nil
}

// routesCheckValid is the RoutesValid condition for a verdict, or nil when
// there is none to report.
func routesCheckValid(spec *synapsev1alpha1.ConfigCheckSpec, rc *synapsev1alpha1.RoutesCheckStatus) *metav1.Condition {
	if spec == nil || !spec.Routes || rc == nil {
		return nil
	}
	c := &metav1.Condition{Type: ConditionRoutesValid}
	switch rc.Result {
	case synapsev1alpha1.ConfigCheckPassed:
		c.Status, c.Reason, c.Message = metav1.ConditionTrue, ReasonRoutesChecked, "Synapse accepted the routes"
	case synapsev1alpha1.ConfigCheckFailed:
		c.Status, c.Reason, c.Message = metav1.ConditionFalse, ReasonCheckConfigFailed, rc.Message
	default:
		c.Status, c.Reason, c.Message = metav1.ConditionUnknown, ReasonCheckConfigNotRun, rc.Message
	}
	return c
}
