package controllers

import (
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	gwv1 "sigs.k8s.io/gateway-api/apis/v1"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// withRoutesChecker has the route controller check routes as it does in the
// operator. The proxy controller keeps no checker: these tests are about the
// routes.
func (e *proxyEnv) withRoutesChecker(now func() time.Time) *record.FakeRecorder {
	e.t.Helper()
	events := record.NewFakeRecorder(50)
	e.routes.Recorder = events
	e.routes.Checker = &jobChecker{Client: e.k8s, Reader: e.k8s, Now: now}
	return events
}

func routesOptIn(policy synapsev1alpha1.ConfigCheckPolicy) func(*synapsev1alpha1.SynapseProxySpec) {
	return func(s *synapsev1alpha1.SynapseProxySpec) {
		s.ConfigCheck = &synapsev1alpha1.ConfigCheckSpec{Policy: policy, Routes: true}
	}
}

func (e *proxyEnv) routesJobs() []batchv1.Job {
	e.t.Helper()
	var list batchv1.JobList
	if err := e.k8s.List(e.ctx, &list, client.InNamespace(e.ns), client.MatchingLabels{proxyPartLabel: proxyPartRoutesCheck}); err != nil {
		e.t.Fatal(err)
	}
	return list.Items
}

func (e *proxyEnv) onlyRoutesJob() batchv1.Job {
	e.t.Helper()
	jobs := e.routesJobs()
	if len(jobs) != 1 {
		e.t.Fatalf("want one routes check Job, have %d", len(jobs))
	}
	return jobs[0]
}

func (e *proxyEnv) routesFile(p *synapsev1alpha1.SynapseProxy) string {
	e.t.Helper()
	var cm corev1.ConfigMap
	if !e.get(proxyUpstreamsName(p).Name, &cm) {
		e.t.Fatal("no routes ConfigMap")
	}
	return cm.Data[UpstreamsKey]
}

// route adds an Ingress for host, handed to the proxy through its own class.
func (e *proxyEnv) route(p *synapsev1alpha1.SynapseProxy, host string, annotations map[string]string) {
	e.t.Helper()
	class := e.ns + "-class"
	var ic networkingv1.IngressClass
	if err := e.k8s.Get(e.ctx, client.ObjectKey{Name: class}, &ic); err != nil {
		e.create(classFor(class, p))
	}
	ing := routedIngress(strings.ReplaceAll(host, ".", "-"), &class, host)
	ing.Namespace = e.ns
	ing.Annotations = annotations
	prefix := networkingv1.PathTypePrefix
	ing.Spec.Rules[0].HTTP.Paths[0].PathType = &prefix
	e.create(ing)
}

func (e *proxyEnv) reloaded(p *synapsev1alpha1.SynapseProxy) {
	e.t.Helper()
	if err := e.k8s.Get(e.ctx, client.ObjectKeyFromObject(p), p); err != nil {
		e.t.Fatal(err)
	}
}

// checkRoutes starts the check of a change and returns its Job, with the
// companion the first pass cannot have made.
func (e *proxyEnv) checkRoutes(p *synapsev1alpha1.SynapseProxy) batchv1.Job {
	e.t.Helper()
	e.renderRoutes(p)
	job := e.onlyRoutesJob()
	e.renderRoutes(p)
	return job
}

func TestRoutesCheck_RefusedChangeKeepsTheOldRoutesAndALaterGoodOneLands(t *testing.T) {
	e := newProxyEnv(t)
	p := e.running(routesOptIn(synapsev1alpha1.ConfigCheckIfPossible))
	events := e.withRoutesChecker(real)
	old := e.routesFile(p)

	e.route(p, "bad.example.com", nil)
	job := e.checkRoutes(p)
	e.ran(job, 1, "warning: noise\nerror: routes: unknown field\n")
	e.renderRoutes(p)
	e.reloaded(p)

	if got := e.routesFile(p); got != old {
		t.Errorf("a refused routes file reached the ConfigMap:\n%s", got)
	}
	rc := p.Status.RoutesCheck
	if rc == nil || rc.Result != synapsev1alpha1.ConfigCheckFailed || !strings.Contains(rc.Message, "error: routes: unknown field") || strings.Contains(rc.Message, "warning:") {
		t.Errorf("status.routesCheck is %+v", rc)
	}
	if got := drain(events); !hasEvent(got, "Warning CheckConfigFailed") {
		t.Errorf("no Warning CheckConfigFailed: %v", got)
	}

	// The refusal stands for what was checked: no second Job, no second Warning.
	e.renderRoutes(p)
	e.renderRoutes(p)
	if len(e.routesJobs()) != 1 {
		t.Errorf("a refused routes file was checked again: %d Jobs", len(e.routesJobs()))
	}
	if got := drain(events); hasEvent(got, "CheckConfigFailed") {
		t.Errorf("the refusal was announced again: %v", got)
	}

	e.reconcile(p)
	c := wantCondition(t, p, ConditionRoutesValid, metav1.ConditionFalse, ReasonCheckConfigFailed)
	if !strings.Contains(c.Message, "error: routes: unknown field") {
		t.Errorf("RoutesValid message is %q", c.Message)
	}
	if meta.FindStatusCondition(p.Status.Conditions, ConditionReady) == nil {
		t.Error("the proxy controller lost its own conditions")
	}

	// Another change is checked on its own and lands once it passes.
	e.route(p, "good.example.com", nil)
	e.renderRoutes(p)
	good := e.onlyRoutesJob()
	e.renderRoutes(p)
	e.ran(good, 0, "")
	e.renderRoutes(p)
	e.reloaded(p)

	if got := e.routesFile(p); !strings.Contains(got, "good.example.com") {
		t.Errorf("a passed routes file did not land:\n%s", got)
	}
	if rc := p.Status.RoutesCheck; rc == nil || rc.Result != synapsev1alpha1.ConfigCheckPassed {
		t.Errorf("status.routesCheck is %+v", rc)
	}
	e.reconcile(p)
	wantCondition(t, p, ConditionRoutesValid, metav1.ConditionTrue, ReasonRoutesChecked)
}

func TestRoutesCheck_ChangesArrivingTogetherAreOneCheck(t *testing.T) {
	e := newProxyEnv(t)
	p := e.running(routesOptIn(synapsev1alpha1.ConfigCheckIfPossible))
	e.withRoutesChecker(real)

	e.route(p, "one.example.com", nil)
	e.renderRoutes(p)
	first := e.onlyRoutesJob()
	e.route(p, "two.example.com", nil)
	e.renderRoutes(p)

	jobs := e.routesJobs()
	if len(jobs) != 1 {
		t.Fatalf("two changes in a row left %d Jobs, want the newer one", len(jobs))
	}
	if jobs[0].Name == first.Name {
		t.Error("the newer routes file was not checked: the Job is the older one")
	}
}

func TestRoutesCheck_TheStickyKeyIsMountedOnlyWhenTheRoutesUseIt(t *testing.T) {
	has := func(job batchv1.Job) bool {
		for _, v := range job.Spec.Template.Spec.Volumes {
			if v.Name == "sticky-key" {
				return true
			}
		}
		return false
	}
	for name, tc := range map[string]struct {
		annotations map[string]string
		want        bool
	}{
		"plain routes":  {nil, false},
		"sticky routes": {map[string]string{"synapse.gen0sec.com/sticky-sessions": "true"}, true},
	} {
		t.Run(name, func(t *testing.T) {
			e := newProxyEnv(t)
			p := e.running(routesOptIn(synapsev1alpha1.ConfigCheckIfPossible))
			e.withRoutesChecker(real)
			e.route(p, "shop.example.com", tc.annotations)
			e.renderRoutes(p)
			job := e.onlyRoutesJob()
			if got := has(job); got != tc.want {
				t.Errorf("sticky-key volume mounted = %v, want %v", got, tc.want)
			}
			for _, v := range job.Spec.Template.Spec.Volumes {
				// The certificate names come as empty files from the companion;
				// no Secret but the config and the sticky key is mounted.
				if v.Secret != nil && v.Name != "config" && v.Name != "sticky-key" {
					t.Errorf("the check pod mounts the Secret %q as %q: it needs no certificates", v.Secret.SecretName, v.Name)
				}
			}
			if !tc.want {
				return
			}
			var vol *corev1.Volume
			for i, v := range job.Spec.Template.Spec.Volumes {
				if v.Name == "sticky-key" {
					vol = &job.Spec.Template.Spec.Volumes[i]
				}
			}
			if vol.Secret == nil || vol.Secret.SecretName != proxyStickyKeyName(p) {
				t.Errorf("the sticky volume is %+v, want the Secret %s", vol.VolumeSource, proxyStickyKeyName(p))
			}
			// The check pod is uid 65532 and the Secret's files are root's: the
			// key is readable only if the mode lets the uid in, through the
			// world bits or through its group.
			mode := int32(0o644)
			if vol.Secret.DefaultMode != nil {
				mode = *vol.Secret.DefaultMode
			}
			sc := job.Spec.Template.Spec.SecurityContext
			group := sc != nil && sc.FSGroup != nil && *sc.FSGroup == checkUID && mode&0o040 != 0
			if mode&0o004 == 0 && !group {
				t.Errorf("the sticky key (mode %04o, pod security context %+v) cannot be read by uid %d", mode, sc, checkUID)
			}
			var sticky, config *corev1.VolumeMount
			ctr := job.Spec.Template.Spec.Containers[0]
			for i, m := range ctr.VolumeMounts {
				switch m.Name {
				case "sticky-key":
					sticky = &ctr.VolumeMounts[i]
				case "config":
					config = &ctr.VolumeMounts[i]
				}
			}
			if sticky == nil || sticky.MountPath != proxyStickyDir || !sticky.ReadOnly {
				t.Errorf("the sticky mount is %+v, want %s read-only", sticky, proxyStickyDir)
			}
			if config == nil {
				t.Error("the config mount is gone")
			} else if got := volumeNamed(t, &appsv1.Deployment{Spec: appsv1.DeploymentSpec{Template: corev1.PodTemplateSpec{Spec: job.Spec.Template.Spec}}}, "config").Secret.SecretName; got != e.configSecretName() {
				t.Errorf("the check mounts config %s, the proxy runs %s", got, e.configSecretName())
			}
		})
	}
}

func TestRoutesCheck_NothingChangesWithTheOptInOff(t *testing.T) {
	e := newProxyEnv(t)
	p := e.running()
	events := e.withRoutesChecker(real)

	e.route(p, "shop.example.com", nil)
	e.renderRoutes(p)
	e.reloaded(p)

	if len(e.routesJobs()) != 0 {
		t.Error("a routes check ran without the opt-in")
	}
	if got := e.routesFile(p); !strings.Contains(got, "shop.example.com") {
		t.Errorf("the routes were held without the opt-in:\n%s", got)
	}
	if p.Status.RoutesCheck != nil {
		t.Errorf("status.routesCheck is %+v", p.Status.RoutesCheck)
	}
	if got := drain(events); hasEvent(got, "CheckConfig") {
		t.Errorf("events without the opt-in: %v", got)
	}
	e.reconcile(p)
	if meta.FindStatusCondition(p.Status.Conditions, ConditionRoutesValid) != nil {
		t.Error("RoutesValid is reported without the opt-in")
	}
}

func TestRoutesCheck_PolicyDecidesWhatAnUncheckedChangeDoes(t *testing.T) {
	late := func() time.Time { return time.Now().Add(checkPatience + time.Minute) }
	for _, policy := range []synapsev1alpha1.ConfigCheckPolicy{synapsev1alpha1.ConfigCheckIfPossible, synapsev1alpha1.ConfigCheckRequired} {
		t.Run(string(policy), func(t *testing.T) {
			e := newProxyEnv(t)
			p := e.running(routesOptIn(policy))
			now := real
			events := e.withRoutesChecker(func() time.Time { return now() })
			old := e.routesFile(p)

			e.route(p, "shop.example.com", nil)
			e.renderRoutes(p) // the Job, which never gives a verdict
			now = late
			res, err := e.routes.Reconcile(e.ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(p)})
			if err != nil {
				t.Fatal(err)
			}
			e.reloaded(p)

			if policy == synapsev1alpha1.ConfigCheckRequired {
				if e.routesFile(p) != old {
					t.Error("an unchecked routes file was applied under policy Required")
				}
				if res.RequeueAfter != checkNotRunRetry {
					t.Errorf("requeue after %v, want %v", res.RequeueAfter, checkNotRunRetry)
				}
				return
			}
			if !strings.Contains(e.routesFile(p), "shop.example.com") {
				t.Error("the routes were held although the check could not run")
			}
			if rc := p.Status.RoutesCheck; rc == nil || rc.Result != synapsev1alpha1.ConfigCheckNotRun {
				t.Errorf("status.routesCheck is %+v", rc)
			}
			if !hasEvent(drain(events), "Warning CheckConfigNotRun") {
				t.Error("no Warning CheckConfigNotRun")
			}
			e.reconcile(p)
			wantCondition(t, p, ConditionRoutesValid, metav1.ConditionUnknown, ReasonCheckConfigNotRun)
		})
	}
}

func TestRoutesCheck_PolicyOffRunsNoCheck(t *testing.T) {
	e := newProxyEnv(t)
	p := e.running(routesOptIn(synapsev1alpha1.ConfigCheckOff))
	e.withRoutesChecker(real)
	e.route(p, "shop.example.com", nil)
	e.renderRoutes(p)
	if len(e.routesJobs()) != 0 || !strings.Contains(e.routesFile(p), "shop.example.com") {
		t.Error("policy Off checked or held the routes")
	}
}

func TestRoutesCheck_TheFirstRoutesFileIsNotHeld(t *testing.T) {
	e := newProxyEnv(t)
	events := e.withRoutesChecker(real)
	p := e.proxy(routesOptIn(synapsev1alpha1.ConfigCheckRequired))
	e.route(p, "shop.example.com", nil)

	e.renderRoutes(p)

	if len(e.routesJobs()) != 0 {
		t.Error("a check ran with no proxy configuration to check against")
	}
	if !strings.Contains(e.routesFile(p), "shop.example.com") {
		t.Error("the proxy waits for its routes: they were held")
	}
	if got := drain(events); !hasEvent(got, "Warning RoutesNotChecked") {
		t.Errorf("no Warning RoutesNotChecked: %v", got)
	}
}

func TestRoutesCheck_ARevertClearsAStaleRefusal(t *testing.T) {
	e := newProxyEnv(t)
	p := e.running(routesOptIn(synapsev1alpha1.ConfigCheckIfPossible))
	e.withRoutesChecker(real)

	e.route(p, "bad.example.com", nil)
	job := e.checkRoutes(p)
	e.ran(job, 1, "error: no\n")
	e.renderRoutes(p)
	e.reloaded(p)
	if p.Status.RoutesCheck == nil || p.Status.RoutesCheck.Result != synapsev1alpha1.ConfigCheckFailed {
		t.Fatalf("status.routesCheck is %+v", p.Status.RoutesCheck)
	}

	ing := &networkingv1.Ingress{}
	if err := e.k8s.Get(e.ctx, client.ObjectKey{Namespace: e.ns, Name: "bad-example-com"}, ing); err != nil {
		t.Fatal(err)
	}
	if err := e.k8s.Delete(e.ctx, ing); err != nil {
		t.Fatal(err)
	}
	// The refusal may have taken the place of one of the routes in use, so
	// they are checked again; their result replaces it.
	e.renderRoutes(p)
	live := e.newRoutesJob(job)
	e.renderRoutes(p)
	e.ran(live, 0, "")
	e.renderRoutes(p)
	e.reloaded(p)
	if rc := p.Status.RoutesCheck; rc == nil || rc.Result != synapsev1alpha1.ConfigCheckPassed {
		t.Errorf("a reverted routes file reports %+v, want the result of the routes in use", rc)
	}
}

func TestRoutesCheck_ConditionFollowsTheOptIn(t *testing.T) {
	e := newProxyEnv(t)
	p := e.running(routesOptIn(synapsev1alpha1.ConfigCheckIfPossible))
	p.Status.RoutesCheck = &synapsev1alpha1.RoutesCheckStatus{Hash: "h", Result: synapsev1alpha1.ConfigCheckFailed, Message: "no"}
	if err := e.k8s.Status().Update(e.ctx, p); err != nil {
		t.Fatal(err)
	}
	e.reconcile(p)
	wantCondition(t, p, ConditionRoutesValid, metav1.ConditionFalse, ReasonCheckConfigFailed)

	e.edit(p, func(s *synapsev1alpha1.SynapseProxySpec) { s.ConfigCheck = nil })
	e.reconcile(p)
	if meta.FindStatusCondition(p.Status.Conditions, ConditionRoutesValid) != nil {
		t.Error("RoutesValid stays after the opt-in is removed")
	}
}

func TestRoutesCheckChanged_PassesOnlyAChangedVerdict(t *testing.T) {
	proxy := func(rc *synapsev1alpha1.RoutesCheckStatus) *synapsev1alpha1.SynapseProxy {
		return &synapsev1alpha1.SynapseProxy{Status: synapsev1alpha1.SynapseProxyStatus{RoutesCheck: rc}}
	}
	failed := &synapsev1alpha1.RoutesCheckStatus{Hash: "a", Result: synapsev1alpha1.ConfigCheckFailed}
	p := routesCheckChanged()
	if !p.Update(event.UpdateEvent{ObjectOld: proxy(nil), ObjectNew: proxy(failed)}) {
		t.Error("a new verdict was not passed")
	}
	if p.Update(event.UpdateEvent{ObjectOld: proxy(failed), ObjectNew: proxy(failed.DeepCopy())}) {
		t.Error("an unchanged verdict was passed")
	}
	if p.Create(event.CreateEvent{Object: proxy(failed)}) {
		t.Error("a create was passed on the verdict alone")
	}
}

func stickyRoute() map[string]string {
	return map[string]string{"synapse.gen0sec.com/sticky-sessions": "true"}
}

func TestRoutesCheck_ARefusalDoesNotOutliveTheConfigItWasMadeWith(t *testing.T) {
	e := newProxyEnv(t)
	p := e.running(routesOptIn(synapsev1alpha1.ConfigCheckIfPossible))
	e.withRoutesChecker(real)
	old := e.routesFile(p)

	e.route(p, "shop.example.com", nil)
	job := e.checkRoutes(p)
	e.ran(job, 1, "error: needs the old config\n")
	e.renderRoutes(p)
	e.reloaded(p)
	if rc := p.Status.RoutesCheck; rc == nil || rc.Result != synapsev1alpha1.ConfigCheckFailed {
		t.Fatalf("status.routesCheck is %+v", rc)
	}
	was := e.configSecretName()

	e.edit(p, func(s *synapsev1alpha1.SynapseProxySpec) { s.Logging = &synapsev1alpha1.LoggingSpec{Level: "debug"} })
	e.reconcile(p)
	if e.configSecretName() == was {
		t.Fatal("the proxy config did not change")
	}
	e.renderRoutes(p)

	if got := e.routesFile(p); got != old {
		t.Errorf("the routes were written without a check against the new config:\n%s", got)
	}
	jobs := e.routesJobs()
	if len(jobs) != 1 || jobs[0].Name == job.Name {
		t.Errorf("the refusal under the old config stood: %d Jobs, first %q, was %q", len(jobs), jobs[0].Name, job.Name)
	}
}

func TestRoutesCheck_RequiredHoldsWhatItCannotCheck(t *testing.T) {
	for name, tc := range map[string]struct {
		annotations map[string]string
		remove      func(e *proxyEnv, p *synapsev1alpha1.SynapseProxy) client.Object
	}{
		"a sticky key Secret that is gone": {stickyRoute(), func(e *proxyEnv, p *synapsev1alpha1.SynapseProxy) client.Object {
			return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: e.ns, Name: proxyStickyKeyName(p)}}
		}},
		"a config Secret that is gone": {nil, func(e *proxyEnv, p *synapsev1alpha1.SynapseProxy) client.Object {
			return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: e.ns, Name: e.configSecretName()}}
		}},
	} {
		t.Run(name, func(t *testing.T) {
			e := newProxyEnv(t)
			p := e.running(routesOptIn(synapsev1alpha1.ConfigCheckRequired))
			events := e.withRoutesChecker(real)
			old := e.routesFile(p)
			if err := e.k8s.Delete(e.ctx, tc.remove(e, p)); err != nil {
				t.Fatal(err)
			}

			e.route(p, "shop.example.com", tc.annotations)
			res, err := e.routes.Reconcile(e.ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(p)})
			if err != nil {
				t.Fatal(err)
			}
			e.reloaded(p)

			if got := e.routesFile(p); got != old {
				t.Errorf("an unchecked routes file was applied under policy Required:\n%s", got)
			}
			if res.RequeueAfter <= 0 {
				t.Error("a held change is not looked at again")
			}
			if got := drain(events); !hasEvent(got, "Warning "+ReasonCheckConfigNotRun) {
				t.Errorf("the hold is silent: %v", got)
			}
			e.reconcile(p)
			wantCondition(t, p, ConditionRoutesValid, metav1.ConditionUnknown, ReasonCheckConfigNotRun)
		})
	}
}

func TestRoutesCheck_IfPossibleAppliesWhatItCannotCheck(t *testing.T) {
	e := newProxyEnv(t)
	p := e.running(routesOptIn(synapsev1alpha1.ConfigCheckIfPossible))
	events := e.withRoutesChecker(real)
	if err := e.k8s.Delete(e.ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: e.ns, Name: proxyStickyKeyName(p)}}); err != nil {
		t.Fatal(err)
	}
	e.route(p, "shop.example.com", stickyRoute())
	e.renderRoutes(p)
	if !strings.Contains(e.routesFile(p), "shop.example.com") {
		t.Error("the routes were held under IfPossible")
	}
	if got := drain(events); !hasEvent(got, "Warning RoutesNotChecked") {
		t.Errorf("no Warning RoutesNotChecked: %v", got)
	}
}

func TestRoutesCheck_AMissingAPIKeySecretDoesNotStopTheCheck(t *testing.T) {
	e := newProxyEnv(t)
	p := e.running(routesOptIn(synapsev1alpha1.ConfigCheckRequired))
	e.withRoutesChecker(real)
	old := e.routesFile(p)
	e.edit(p, func(s *synapsev1alpha1.SynapseProxySpec) {
		s.Platform = &synapsev1alpha1.PlatformSpec{APIKeySecretRef: &synapsev1alpha1.SecretKeyReference{Name: "gone", Key: "k"}}
	})

	e.route(p, "shop.example.com", nil)
	e.renderRoutes(p)

	if len(e.routesJobs()) != 1 {
		t.Errorf("%d routes check Jobs, want the check to run", len(e.routesJobs()))
	}
	if got := e.routesFile(p); got != old {
		t.Error("the routes were applied without a verdict under policy Required")
	}
}

func TestRoutesCheck_AHoldIsSaidOnce(t *testing.T) {
	for name, tc := range map[string]struct {
		policy synapsev1alpha1.ConfigCheckPolicy
		stuck  bool
		reason string
	}{
		"image pull":       {synapsev1alpha1.ConfigCheckIfPossible, true, ReasonCheckImageNotPulled},
		"required not run": {synapsev1alpha1.ConfigCheckRequired, false, ReasonCheckConfigNotRun},
	} {
		t.Run(name, func(t *testing.T) {
			e := newProxyEnv(t)
			p := e.running(routesOptIn(tc.policy))
			now := real
			events := e.withRoutesChecker(func() time.Time { return now() })
			e.route(p, "shop.example.com", nil)
			job := e.checkRoutes(p)
			if tc.stuck {
				e.stuck(job, "ImagePullBackOff")
			} else {
				now = func() time.Time { return time.Now().Add(checkPatience + time.Minute) }
			}
			e.renderRoutes(p)
			e.reloaded(p)

			got := drain(events)
			if !hasEvent(got, "Warning "+tc.reason) {
				t.Errorf("no Warning %s: %v", tc.reason, got)
			}
			rc := p.Status.RoutesCheck
			if rc == nil || rc.Reason != tc.reason || rc.Message == "" || rc.Result != "" {
				t.Errorf("status.routesCheck is %+v, want the reason %s and no result", rc, tc.reason)
			}
			e.reconcile(p)
			c := wantCondition(t, p, ConditionRoutesValid, metav1.ConditionUnknown, tc.reason)
			if c.Message == "" {
				t.Error("RoutesValid has no message")
			}

			e.renderRoutes(p)
			if got := drain(events); hasEvent(got, "Warning "+tc.reason) {
				t.Errorf("the hold was announced again: %v", got)
			}
		})
	}
}

func TestRoutesCheck_APassedVerdictOutlivesTheWrite(t *testing.T) {
	e := newProxyEnv(t)
	p := e.running(routesOptIn(synapsev1alpha1.ConfigCheckIfPossible))
	e.withRoutesChecker(real)
	e.route(p, "shop.example.com", nil)
	job := e.checkRoutes(p)
	e.ran(job, 0, "")
	e.renderRoutes(p)
	e.renderRoutes(p)
	e.renderRoutes(p)
	e.reloaded(p)

	if !strings.Contains(e.routesFile(p), "shop.example.com") {
		t.Fatal("the passed routes did not land")
	}
	if rc := p.Status.RoutesCheck; rc == nil || rc.Result != synapsev1alpha1.ConfigCheckPassed {
		t.Fatalf("status.routesCheck is %+v after the write", rc)
	}
	e.reconcile(p)
	wantCondition(t, p, ConditionRoutesValid, metav1.ConditionTrue, ReasonRoutesChecked)
}

func TestRoutesCheck_TheStickyKeyIsRedactedFromWhatSynapseSays(t *testing.T) {
	e := newProxyEnv(t)
	p := e.running(routesOptIn(synapsev1alpha1.ConfigCheckIfPossible))
	e.withRoutesChecker(real)
	var secret corev1.Secret
	if !e.get(proxyStickyKeyName(p), &secret) {
		t.Fatal("no sticky key Secret")
	}
	key := string(secret.Data[proxyStickyKey])

	e.route(p, "shop.example.com", stickyRoute())
	job := e.checkRoutes(p)
	e.ran(job, 1, "error: bad sticky key "+key+" in the file\n")
	e.renderRoutes(p)
	e.reloaded(p)

	rc := p.Status.RoutesCheck
	if rc == nil || rc.Result != synapsev1alpha1.ConfigCheckFailed {
		t.Fatalf("status.routesCheck is %+v", rc)
	}
	if strings.Contains(rc.Message, key) || !strings.Contains(rc.Message, "[redacted]") {
		t.Errorf("the sticky key reached the status: %q", rc.Message)
	}
}

func TestRoutesCheck_AHeldRouteIsNotReportedProgrammed(t *testing.T) {
	heldGateway(t, false)
}

func TestRoutesCheck_AHoldLeavesTheStatusOfAKnownGateway(t *testing.T) {
	heldGateway(t, true)
}

func heldGateway(t *testing.T, known bool) {
	t.Helper()
	if !gatewayAPIServed(t) {
		t.Skip("the test API server is too old for the Gateway API's CRDs")
	}
	e := newProxyEnv(t)
	e.routes.GatewayAPI = true
	p := e.running(routesOptIn(synapsev1alpha1.ConfigCheckIfPossible))
	e.withRoutesChecker(real)

	class := gwClass(e.ns, e.ns, "edge")
	class.Generation = 0
	e.create(&class)
	gw := gateway(e.ns, "web", httpListener("http", 80, "gw.example.com"))
	gw.Generation, gw.Spec.GatewayClassName = 0, gwv1.ObjectName(e.ns)
	e.create(&gw)
	if known {
		gw.Status.Conditions = []metav1.Condition{{Type: "Programmed", Status: metav1.ConditionTrue, Reason: "Programmed", Message: "earlier", LastTransitionTime: metav1.Now()}}
		if err := e.k8s.Status().Update(e.ctx, &gw); err != nil {
			t.Fatal(err)
		}
	}
	rule := gwv1.HTTPRouteRule{}
	rule.BackendRefs = []gwv1.HTTPBackendRef{backendRef(e.ns, "svc")}
	rt := httpRoute("shop", nil, rule)
	rt.Generation, rt.CreationTimestamp, rt.Namespace = 0, metav1.Time{}, e.ns
	rt.Spec.ParentRefs = []gwv1.ParentReference{{Namespace: ptr(gwv1.Namespace(e.ns)), Name: "web"}}
	e.create(&rt)
	e.create(&corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Namespace: e.ns, Name: "svc"},
		Spec:       corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 80, TargetPort: intstr.FromInt32(8080)}}},
	})

	e.renderRoutes(p)
	if len(e.routesJobs()) != 1 {
		t.Fatalf("the change was not held for a check: %d Jobs", len(e.routesJobs()))
	}
	if err := e.k8s.Get(e.ctx, client.ObjectKeyFromObject(&gw), &gw); err != nil {
		t.Fatal(err)
	}
	prog := meta.FindStatusCondition(gw.Status.Conditions, "Programmed")
	switch {
	case known && (prog == nil || prog.Status != metav1.ConditionTrue || prog.Message != "earlier"):
		t.Errorf("a known Gateway's status was overwritten while held: %+v", gw.Status.Conditions)
	case !known && (prog == nil || prog.Status != metav1.ConditionFalse || prog.Reason != "RoutesHeld"):
		t.Errorf("a new Gateway is not Programmed=False/RoutesHeld while held: %+v", gw.Status.Conditions)
	}
	if err := e.k8s.Get(e.ctx, client.ObjectKeyFromObject(&rt), &rt); err != nil {
		t.Fatal(err)
	}
	if !known && len(rt.Status.Parents) == 0 {
		t.Error("a new HTTPRoute has no status while its change is held")
	}
}

func TestRoutesCheck_RequiredHoldsWhenOnlyOneOfTheRoutesAndTheDeploymentIsMissing(t *testing.T) {
	t.Run("routes ConfigMap gone: the check runs against the Deployment", func(t *testing.T) {
		e := newProxyEnv(t)
		p := e.running(routesOptIn(synapsev1alpha1.ConfigCheckRequired))
		e.withRoutesChecker(real)
		if err := e.k8s.Delete(e.ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: e.ns, Name: proxyUpstreamsName(p).Name}}); err != nil {
			t.Fatal(err)
		}
		e.route(p, "shop.example.com", nil)
		e.renderRoutes(p)
		if len(e.routesJobs()) != 1 {
			t.Errorf("%d routes check Jobs, want the check to run", len(e.routesJobs()))
		}
		var cm corev1.ConfigMap
		if e.get(proxyUpstreamsName(p).Name, &cm) {
			t.Errorf("routes were written unchecked under Required:\n%s", cm.Data[UpstreamsKey])
		}
	})
	t.Run("Deployment gone: held", func(t *testing.T) {
		e := newProxyEnv(t)
		p := e.running(routesOptIn(synapsev1alpha1.ConfigCheckRequired))
		events := e.withRoutesChecker(real)
		old := e.routesFile(p)
		if err := e.k8s.Delete(e.ctx, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: e.ns, Name: p.Name}}); err != nil {
			t.Fatal(err)
		}
		e.route(p, "shop.example.com", nil)
		res, err := e.routes.Reconcile(e.ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(p)})
		if err != nil {
			t.Fatal(err)
		}
		if got := e.routesFile(p); got != old {
			t.Errorf("an unchecked routes file was applied under policy Required:\n%s", got)
		}
		if res.RequeueAfter <= 0 {
			t.Error("a held change is not looked at again")
		}
		if got := drain(events); !hasEvent(got, "Warning "+ReasonCheckConfigNotRun) {
			t.Errorf("the hold is silent: %v", got)
		}
	})
}

func TestRoutesCheck_AHoldDoesNotEraseARefusal(t *testing.T) {
	e := newProxyEnv(t)
	p := e.running(routesOptIn(synapsev1alpha1.ConfigCheckRequired))
	e.withRoutesChecker(real)
	e.route(p, "shop.example.com", stickyRoute())
	job := e.checkRoutes(p)
	e.ran(job, 1, "error: no\n")
	e.renderRoutes(p)

	if err := e.k8s.Delete(e.ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: e.ns, Name: proxyStickyKeyName(p)}}); err != nil {
		t.Fatal(err)
	}
	e.renderRoutes(p)
	e.reloaded(p)
	if rc := p.Status.RoutesCheck; rc == nil || rc.Result != synapsev1alpha1.ConfigCheckFailed {
		t.Fatalf("a hold replaced the refusal: %+v", rc)
	}

	e.reconcile(p)
	e.renderRoutes(p)
	e.reloaded(p)
	if n := len(e.routesJobs()); n != 1 {
		t.Errorf("%d routes check Jobs, want the refused candidate not checked again", n)
	}
	if rc := p.Status.RoutesCheck; rc == nil || rc.Result != synapsev1alpha1.ConfigCheckFailed {
		t.Errorf("status.routesCheck is %+v, want the refusal", rc)
	}
}
