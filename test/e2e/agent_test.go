//go:build e2e

package e2e

import (
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// The cluster cannot be relied on to run the agent's BPF datapath, so none of
// these tests waits for an agent pod to be Ready: they look at what the
// operator writes, at what its configuration check says, and at what a delete
// leaves on the node.

const (
	agentNamespace = "e2e-agent"
	// What a user sees of an agent. Written out here, as for the proxy.
	agentFinalizer     = "synapse.gen0sec.com/baseline-cleanup"
	agentLabelKey      = "synapse.gen0sec.com/agent"
	agentRestartHash   = "synapse.gen0sec.com/restart-config-hash"
	reasonRendered     = "Rendered"
	reasonBaselineGone = "BaselineRemoved"
	// The node's directory of an agent that sets no hostPath, and the file
	// names in it.
	agentBaselineRoot = "/var/lib/synapse-operator/agents"
	baselineFileName  = "edge-baseline.bin"
	baselineUDPName   = "edge-baseline.bin.udp"
	// A hostPath the agent chooses.
	customBaselineDir = "/var/lib/e2e-baseline"
	cleanupImage      = "synapse-operator-e2e-cleanup:local"
)

// nodeShell runs a script on the node, which is the cluster's container: the
// agent's hostPath is a directory in it.
func nodeShell(t *testing.T, script string) string {
	t.Helper()
	name := os.Getenv("E2E_CLUSTER")
	if name == "" {
		name = "synapse-operator-e2e"
	}
	out, err := exec.Command("docker", "exec", name, "sh", "-c", script).CombinedOutput()
	if err != nil {
		t.Fatalf("on the node, %q: %v: %s", script, err, out)
	}
	return strings.TrimSpace(string(out))
}

// onNode reports whether the path exists on the node.
func onNode(t *testing.T, path string) bool {
	t.Helper()
	return nodeShell(t, fmt.Sprintf("if [ -e %q ]; then echo yes; else echo no; fi", path)) == "yes"
}

func (c *cluster) agentKey(name string) types.NamespacedName {
	return types.NamespacedName{Namespace: agentNamespace, Name: name}
}

func (c *cluster) getAgent(name string) (*synapsev1alpha1.SynapseAgent, error) {
	var a synapsev1alpha1.SynapseAgent
	if err := c.k8s.Get(c.ctx, c.agentKey(name), &a); err != nil {
		return nil, err
	}
	return &a, nil
}

// freshAgentNamespace removes what an earlier run left, in the cluster and on
// the node, and makes the namespace anew. An agent of a deleted namespace
// that holds the finalizer is let go by the operator, so this waits for it.
func (c *cluster) freshAgentNamespace(t *testing.T) {
	t.Helper()
	eventually(t, soon, "the operator is available", c.operatorAvailable)
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: agentNamespace}}
	remove := func() {
		if err := c.k8s.Delete(c.ctx, ns); client.IgnoreNotFound(err) != nil {
			t.Error(err)
		}
		eventually(t, teardown, "the agent namespace is removed", func() string {
			if err := c.k8s.Get(c.ctx, client.ObjectKeyFromObject(ns), &corev1.Namespace{}); !apierrors.IsNotFound(err) {
				return fmt.Sprintf("it is still there (%v)", err)
			}
			return ""
		})
		nodeShell(t, fmt.Sprintf("rm -rf %q %q", agentBaselineRoot, customBaselineDir))
	}
	remove()
	t.Cleanup(remove)
	c.create(t, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: agentNamespace}})
}

func (c *cluster) newAgent(t *testing.T, name string, change func(*synapsev1alpha1.SynapseAgentSpec)) *synapsev1alpha1.SynapseAgent {
	t.Helper()
	a := &synapsev1alpha1.SynapseAgent{
		ObjectMeta: metav1.ObjectMeta{Namespace: agentNamespace, Name: name},
		Spec:       synapsev1alpha1.SynapseAgentSpec{Image: c.synapseImage},
	}
	if change != nil {
		change(&a.Spec)
	}
	c.create(t, a)
	return a
}

func baseline(change func(*synapsev1alpha1.EdgeBaselineSpec)) func(*synapsev1alpha1.SynapseAgentSpec) {
	return func(s *synapsev1alpha1.SynapseAgentSpec) {
		b := &synapsev1alpha1.EdgeBaselineSpec{Enabled: true}
		if change != nil {
			change(b)
		}
		s.EastWest = &synapsev1alpha1.AgentEastWestSpec{Baseline: b}
	}
}

// agentCondition reports "" when the agent has the condition with the status
// and reason, at its current generation.
func (c *cluster) agentCondition(name, typ string, status metav1.ConditionStatus, reason string) string {
	a, err := c.getAgent(name)
	if err != nil {
		return err.Error()
	}
	cond := meta.FindStatusCondition(a.Status.Conditions, typ)
	switch {
	case cond == nil:
		return "no " + typ + " condition"
	case cond.ObservedGeneration != a.Generation:
		return typ + " is of an earlier spec"
	case cond.Status != status || cond.Reason != reason:
		return fmt.Sprintf("%s is %s/%s: %s", typ, cond.Status, cond.Reason, cond.Message)
	}
	return ""
}

func (c *cluster) agentVerdict(name string) (synapsev1alpha1.ConfigCheckResult, error) {
	a, err := c.getAgent(name)
	if err != nil || a.Status.ConfigCheck == nil {
		return "", err
	}
	return a.Status.ConfigCheck.Result, nil
}

func (c *cluster) agentDaemonSet(name string) (*appsv1.DaemonSet, error) {
	var ds appsv1.DaemonSet
	if err := c.k8s.Get(c.ctx, c.agentKey(name), &ds); err != nil {
		return nil, err
	}
	return &ds, nil
}

// agentPodOnNode reports "" once a pod of the agent is bound to a node. It
// need not be Ready, or even running.
func (c *cluster) agentPodOnNode(name string) string {
	var pods corev1.PodList
	if err := c.k8s.List(c.ctx, &pods, client.InNamespace(agentNamespace), client.MatchingLabels{agentLabelKey: name}); err != nil {
		return err.Error()
	}
	for _, p := range pods.Items {
		if p.Spec.NodeName != "" {
			return ""
		}
	}
	return fmt.Sprintf("%d pods, none on a node", len(pods.Items))
}

func volume(spec corev1.PodSpec, name string) *corev1.Volume {
	for i := range spec.Volumes {
		if spec.Volumes[i].Name == name {
			return &spec.Volumes[i]
		}
	}
	return nil
}

// agentEvent reports "" when the agent has an event of the type and reason.
func (c *cluster) agentEvent(name, eventType, reason string) string {
	var events corev1.EventList
	if err := c.k8s.List(c.ctx, &events, client.InNamespace(agentNamespace)); err != nil {
		return err.Error()
	}
	for _, e := range events.Items {
		if e.InvolvedObject.Kind == "SynapseAgent" && e.InvolvedObject.Name == name && e.Type == eventType && e.Reason == reason {
			return ""
		}
	}
	return fmt.Sprintf("no %s event %s", eventType, reason)
}

// The rendered DaemonSet, the verdict of the configuration check and the
// check pod's hardening, for an agent with a baseline.
func TestAgentRenderedAndChecked(t *testing.T) {
	c := newCluster(t)
	c.freshAgentNamespace(t)
	name := "node-agent"
	c.newAgent(t, name, baseline(func(b *synapsev1alpha1.EdgeBaselineSpec) {
		b.UDP = &synapsev1alpha1.EdgeBaselineUDPSpec{Enabled: true}
		b.RemoveOnDelete = true
	}))

	eventually(t, afterASync, "the agent's config is valid", func() string {
		return c.agentCondition(name, conditionConfigValid, metav1.ConditionTrue, reasonRendered)
	})
	eventually(t, afterASync, "the check has a verdict", func() string {
		if r, err := c.agentVerdict(name); err != nil || r != synapsev1alpha1.ConfigCheckPassed {
			return fmt.Sprintf("status.configCheck.result is %q (%v)", r, err)
		}
		return ""
	})
	a, err := c.getAgent(name)
	if err != nil {
		t.Fatal(err)
	}
	if a.Status.ConfigCheck.Generation != a.Generation {
		t.Errorf("the verdict is of generation %d, the agent is at %d", a.Status.ConfigCheck.Generation, a.Generation)
	}
	if !slices.Contains(a.Finalizers, agentFinalizer) {
		t.Errorf("an agent with removeOnDelete has finalizers %v, want %s", a.Finalizers, agentFinalizer)
	}

	// The check pod: Synapse's own image and --check-config, and nothing of
	// the node.
	var jobs batchv1.JobList
	if err := c.k8s.List(c.ctx, &jobs, client.InNamespace(agentNamespace), client.MatchingLabels{checkForLabel: name}); err != nil {
		t.Fatal(err)
	}
	if len(jobs.Items) != 1 {
		t.Fatalf("the agent has %d check Jobs, want 1", len(jobs.Items))
	}
	var pods corev1.PodList
	if err := c.k8s.List(c.ctx, &pods, client.InNamespace(agentNamespace), client.MatchingLabels{"job-name": jobs.Items[0].Name}); err != nil {
		t.Fatal(err)
	}
	if len(pods.Items) != 1 {
		t.Fatalf("the check Job has %d pods, want 1", len(pods.Items))
	}
	check := pods.Items[0].Spec
	if got := check.Containers[0].Image; got != c.synapseImage {
		t.Errorf("the check runs %s, want the agent's image %s", got, c.synapseImage)
	}
	if !slices.Contains(check.Containers[0].Args, "--check-config") {
		t.Errorf("the check's args are %v, want --check-config", check.Containers[0].Args)
	}
	for _, v := range check.Volumes {
		if v.HostPath != nil {
			t.Errorf("the check pod mounts the host path %s", v.HostPath.Path)
		}
	}
	if sc := check.Containers[0].SecurityContext; sc == nil || sc.Privileged == nil || *sc.Privileged {
		t.Errorf("the check pod is privileged: %+v", sc)
	}
	if check.HostNetwork || check.HostPID || check.HostIPC {
		t.Errorf("the check pod uses the host's namespaces")
	}

	// The DaemonSet is written once the check has passed.
	var ds *appsv1.DaemonSet
	eventually(t, soon, "the DaemonSet exists", func() string {
		var err error
		ds, err = c.agentDaemonSet(name)
		if err != nil {
			return err.Error()
		}
		return ""
	})
	if !metav1.IsControlledBy(ds, a) {
		t.Errorf("the DaemonSet is not controlled by the agent: %+v", ds.OwnerReferences)
	}
	if ds.Spec.Selector == nil || ds.Spec.Selector.MatchLabels[agentLabelKey] != name {
		t.Errorf("the DaemonSet selects %+v, want %s=%s", ds.Spec.Selector, agentLabelKey, name)
	}
	if ds.Spec.Template.Annotations[agentRestartHash] == "" {
		t.Errorf("the pod template has no %s annotation", agentRestartHash)
	}
	pod := ds.Spec.Template.Spec
	if len(pod.Containers) != 1 || pod.Containers[0].Image != c.synapseImage {
		t.Fatalf("the DaemonSet's containers are %+v, want one running %s", pod.Containers, c.synapseImage)
	}
	if sc := pod.Containers[0].SecurityContext; sc == nil || sc.Privileged == nil || !*sc.Privileged {
		t.Errorf("the agent container is not privileged: %+v", sc)
	}
	if !pod.HostNetwork {
		t.Errorf("the agent pod is not on the host network")
	}
	want := agentBaselineRoot + "/" + agentNamespace + "/" + name
	if v := volume(pod, "edge-baseline"); v == nil || v.HostPath == nil || v.HostPath.Path != want ||
		v.HostPath.Type == nil || *v.HostPath.Type != corev1.HostPathDirectoryOrCreate {
		t.Errorf("the baseline volume is %+v, want a DirectoryOrCreate hostPath %s", v, want)
	}
	if !slices.ContainsFunc(pod.Containers[0].VolumeMounts, func(m corev1.VolumeMount) bool {
		return m.Name == "edge-baseline" && m.MountPath == "/var/lib/synapse-baseline"
	}) {
		t.Errorf("the agent container does not mount the baseline: %+v", pod.Containers[0].VolumeMounts)
	}
	var secret corev1.Secret
	if err := c.k8s.Get(c.ctx, c.agentKey(name+"-config"), &secret); err != nil {
		t.Fatal(err)
	}
	config := string(secret.Data["config.yaml"])
	for _, line := range []string{"path: /var/lib/synapse-baseline/edge-baseline.bin", "udp:"} {
		if !strings.Contains(config, line) {
			t.Errorf("the rendered config has no %q:\n%s", line, config)
		}
	}
}

// A configuration Synapse refuses is held: no DaemonSet is written, the
// refusal carries Synapse's error line, and a fix is applied.
func TestAgentCheckRefusal(t *testing.T) {
	c := newCluster(t)
	c.freshAgentNamespace(t)
	name := "refused-agent"
	c.newAgent(t, name, func(s *synapsev1alpha1.SynapseAgentSpec) {
		s.Config = &runtime.RawExtension{Raw: []byte(`{"east_west":{"detections":{"enabled":"maybe"}}}`)}
	})

	eventually(t, afterASync, "the refusal is reported", func() string {
		return c.agentCondition(name, conditionConfigValid, metav1.ConditionFalse, reasonCheckFailed)
	})
	a, err := c.getAgent(name)
	if err != nil {
		t.Fatal(err)
	}
	if msg := meta.FindStatusCondition(a.Status.Conditions, conditionConfigValid).Message; !strings.Contains(msg, "detections.enabled") {
		t.Errorf("the refusal says %q, want Synapse's error line about east_west.detections.enabled", msg)
	}
	if r, err := c.agentVerdict(name); err != nil || r != synapsev1alpha1.ConfigCheckFailed {
		t.Errorf("status.configCheck.result is %q (%v), want Failed", r, err)
	}
	if reason := c.agentCondition(name, conditionReady, metav1.ConditionFalse, reasonConfigInvalid); reason != "" {
		t.Errorf("a refused configuration leaves the agent %s", reason)
	}
	// Held before its first write: nothing of the agent is there. A hold
	// seen once may only be one not yet undone, so it is watched.
	for i := 0; i < 20; i++ {
		if _, err := c.agentDaemonSet(name); !apierrors.IsNotFound(err) {
			t.Fatalf("a refused configuration reached the cluster as a DaemonSet (%v)", err)
		}
		if err := c.k8s.Get(c.ctx, c.agentKey(name+"-config"), &corev1.Secret{}); !apierrors.IsNotFound(err) {
			t.Fatalf("a refused configuration reached the cluster as a Secret (%v)", err)
		}
		time.Sleep(time.Second)
	}

	err = retryUpdateAgent(t, c, name, func(s *synapsev1alpha1.SynapseAgentSpec) { s.Config = nil })
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, afterASync, "the fixed config is valid", func() string {
		return c.agentCondition(name, conditionConfigValid, metav1.ConditionTrue, reasonRendered)
	})
	eventually(t, soon, "the fixed config is applied", func() string {
		_, err := c.agentDaemonSet(name)
		if err != nil {
			return err.Error()
		}
		return ""
	})
	if r, err := c.agentVerdict(name); err != nil || r != synapsev1alpha1.ConfigCheckPassed {
		t.Errorf("status.configCheck.result is %q (%v) after the fix, want Passed", r, err)
	}
}

// With the check off, no Job is made and no verdict is recorded.
func TestAgentCheckOffRunsNoJob(t *testing.T) {
	c := newCluster(t)
	c.freshAgentNamespace(t)
	name := "unchecked-agent"
	c.newAgent(t, name, func(s *synapsev1alpha1.SynapseAgentSpec) {
		s.ConfigCheck = &synapsev1alpha1.ConfigCheckSpec{Policy: synapsev1alpha1.ConfigCheckOff}
	})
	eventually(t, afterASync, "the DaemonSet exists", func() string {
		_, err := c.agentDaemonSet(name)
		if err != nil {
			return err.Error()
		}
		return ""
	})
	eventually(t, soon, "the agent's config is valid", func() string {
		return c.agentCondition(name, conditionConfigValid, metav1.ConditionTrue, reasonRendered)
	})
	var jobs batchv1.JobList
	if err := c.k8s.List(c.ctx, &jobs, client.InNamespace(agentNamespace), client.MatchingLabels{checkForLabel: name}); err != nil {
		t.Fatal(err)
	}
	if len(jobs.Items) != 0 {
		t.Errorf("policy Off made %d check Jobs", len(jobs.Items))
	}
	if a, err := c.getAgent(name); err != nil || a.Status.ConfigCheck != nil {
		t.Errorf("policy Off recorded %+v (%v)", a.Status.ConfigCheck, err)
	}
}

// runAgentDelete creates an agent, puts the two baseline files on the node,
// deletes the agent, and returns once the agent is gone. The directory is
// the one the agent's baseline is in.
func (c *cluster) agentDeleted(t *testing.T, name, dir string, files []string, spec func(*synapsev1alpha1.SynapseAgentSpec)) {
	t.Helper()
	c.newAgent(t, name, spec)
	eventually(t, afterASync, "an agent pod is on the node", func() string { return c.agentPodOnNode(name) })
	nodeShell(t, fmt.Sprintf("mkdir -p %q", dir))
	for _, f := range files {
		nodeShell(t, fmt.Sprintf("echo learned > %q/%s", dir, f))
	}
	a, err := c.getAgent(name)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.k8s.Delete(c.ctx, a); err != nil {
		t.Fatal(err)
	}
	eventually(t, afterASync, "the agent is gone", func() string {
		if _, err := c.getAgent(name); !apierrors.IsNotFound(err) {
			return fmt.Sprintf("it is still there (%v)", err)
		}
		return ""
	})
}

// With removeOnDelete and no hostPath, the agent's directory on the node goes
// with its two baseline files, and the finalizer is released.
func TestAgentBaselineRemovedOnDelete(t *testing.T) {
	c := newCluster(t)
	c.freshAgentNamespace(t)
	name := "clean-agent"
	dir := agentBaselineRoot + "/" + agentNamespace + "/" + name
	other := agentBaselineRoot + "/" + agentNamespace + "/another-agent"
	nodeShell(t, fmt.Sprintf("mkdir -p %q && echo learned > %q/%s", other, other, baselineFileName))

	c.agentDeleted(t, name, dir, []string{baselineFileName, baselineUDPName}, func(s *synapsev1alpha1.SynapseAgentSpec) {
		baseline(func(b *synapsev1alpha1.EdgeBaselineSpec) {
			b.UDP = &synapsev1alpha1.EdgeBaselineUDPSpec{Enabled: true}
			b.RemoveOnDelete = true
		})(s)
	})

	for _, f := range []string{baselineFileName, baselineUDPName} {
		if onNode(t, dir+"/"+f) {
			t.Errorf("%s is still on the node", f)
		}
	}
	if onNode(t, dir) {
		t.Errorf("the agent's directory %s is still on the node", dir)
	}
	if !onNode(t, other+"/"+baselineFileName) {
		t.Errorf("the baseline of another agent was removed")
	}
	if reason := c.agentEvent(name, corev1.EventTypeNormal, reasonBaselineGone); reason != "" {
		t.Error(reason)
	}
	if reason := c.agentEvent(name, corev1.EventTypeWarning, "BaselineCleanupSkipped"); reason == "" {
		t.Errorf("the cleanup was skipped, not done")
	}
}

// With a hostPath the user chose, only the two baseline files go: the rest of
// the directory is not the operator's.
func TestAgentBaselineCustomHostPath(t *testing.T) {
	c := newCluster(t)
	c.freshAgentNamespace(t)
	name := "custom-agent"
	nodeShell(t, fmt.Sprintf("mkdir -p %q && echo mine > %q/keep.txt", customBaselineDir, customBaselineDir))

	c.agentDeleted(t, name, customBaselineDir, []string{baselineFileName, baselineUDPName}, func(s *synapsev1alpha1.SynapseAgentSpec) {
		baseline(func(b *synapsev1alpha1.EdgeBaselineSpec) {
			b.UDP = &synapsev1alpha1.EdgeBaselineUDPSpec{Enabled: true}
			b.RemoveOnDelete = true
			b.HostPath = customBaselineDir
		})(s)
	})

	for _, f := range []string{baselineFileName, baselineUDPName} {
		if onNode(t, customBaselineDir+"/"+f) {
			t.Errorf("%s is still on the node", f)
		}
	}
	if !onNode(t, customBaselineDir+"/keep.txt") {
		t.Errorf("a file of the user's in the hostPath was removed")
	}
	if reason := c.agentEvent(name, corev1.EventTypeNormal, reasonBaselineGone); reason != "" {
		t.Error(reason)
	}
}

// Without removeOnDelete the agent has no finalizer and its files stay.
func TestAgentBaselineKeptByDefault(t *testing.T) {
	c := newCluster(t)
	c.freshAgentNamespace(t)
	name := "keeping-agent"
	dir := agentBaselineRoot + "/" + agentNamespace + "/" + name
	c.newAgent(t, name, baseline(nil))
	eventually(t, afterASync, "the agent's config is valid", func() string {
		return c.agentCondition(name, conditionConfigValid, metav1.ConditionTrue, reasonRendered)
	})
	if a, err := c.getAgent(name); err != nil || len(a.Finalizers) != 0 {
		t.Fatalf("an agent without removeOnDelete has finalizers %v (%v)", a.Finalizers, err)
	}
	if err := c.k8s.Delete(c.ctx, &synapsev1alpha1.SynapseAgent{ObjectMeta: metav1.ObjectMeta{Namespace: agentNamespace, Name: name}}); err != nil {
		t.Fatal(err)
	}
	nodeShell(t, fmt.Sprintf("mkdir -p %q && echo learned > %q/%s", dir, dir, baselineFileName))
	eventually(t, soon, "the agent is gone", func() string {
		if _, err := c.getAgent(name); !apierrors.IsNotFound(err) {
			return fmt.Sprintf("it is still there (%v)", err)
		}
		return ""
	})
	if !onNode(t, dir+"/"+baselineFileName) {
		t.Errorf("the baseline file was removed without removeOnDelete")
	}
	if reason := c.agentEvent(name, corev1.EventTypeNormal, reasonBaselineGone); reason == "" {
		t.Errorf("a cleanup ran without removeOnDelete")
	}
}

func retryUpdateAgent(t *testing.T, c *cluster, name string, change func(*synapsev1alpha1.SynapseAgentSpec)) error {
	t.Helper()
	for i := 0; ; i++ {
		a, err := c.getAgent(name)
		if err != nil {
			return err
		}
		change(&a.Spec)
		if err = c.k8s.Update(c.ctx, a); err == nil || !apierrors.IsConflict(err) || i == 5 {
			return err
		}
	}
}
