package manager

import (
	"context"
	"testing"

	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/kubernetes/pkg/controller"

	corev1 "k8s.io/api/core/v1"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhfake "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned/fake"
)

func TestGetResourceGraph(t *testing.T) {
	const ns = "default"
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(ns, kubeClient, lhClient, controller.NoResyncPeriodFunc())
	lh := lhClient.LonghornV1beta2()
	ctx := context.TODO()
	meta := func(name string) metav1.ObjectMeta { return metav1.ObjectMeta{Name: name, Namespace: ns} }

	for _, name := range []string{"node-a", "node-b"} {
		if _, err := lh.Nodes(ns).Create(ctx, &longhorn.Node{ObjectMeta: meta(name)}, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"vol", "vol-stopped"} {
		if _, err := lh.Volumes(ns).Create(ctx, &longhorn.Volume{ObjectMeta: meta(name)}, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"r-rw", "r-desired", "r-stopped"} {
		volume := "vol"
		if name == "r-stopped" {
			volume = "vol-stopped"
		}
		r := &longhorn.Replica{ObjectMeta: meta(name), Spec: longhorn.ReplicaSpec{InstanceSpec: longhorn.InstanceSpec{VolumeName: volume}}}
		if _, err := lh.Replicas(ns).Create(ctx, r, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	engines := []*longhorn.Engine{
		{
			ObjectMeta: meta("e-1"),
			Spec: longhorn.EngineSpec{
				InstanceSpec:      longhorn.InstanceSpec{VolumeName: "vol", NodeID: "node-b"},
				ReplicaAddressMap: map[string]string{"r-rw": "addr-1", "r-desired": "addr-2"},
			},
			Status: longhorn.EngineStatus{
				InstanceStatus: longhorn.InstanceStatus{CurrentState: longhorn.InstanceStateRunning},
				// Keys that are not replica names must not produce edges.
				ReplicaModeMap: map[string]longhorn.ReplicaMode{"r-rw": longhorn.ReplicaModeRW, "UNKNOWN-tcp://x": longhorn.ReplicaModeERR},
			},
		},
		{
			ObjectMeta: meta("e-stopped"),
			Spec: longhorn.EngineSpec{
				InstanceSpec:      longhorn.InstanceSpec{VolumeName: "vol-stopped"},
				ReplicaAddressMap: map[string]string{"r-stopped": "addr-3"},
			},
			Status: longhorn.EngineStatus{
				InstanceStatus: longhorn.InstanceStatus{CurrentState: longhorn.InstanceStateStopped},
				ReplicaModeMap: map[string]longhorn.ReplicaMode{"r-stopped": longhorn.ReplicaModeRW},
			},
		},
	}
	for _, e := range engines {
		if _, err := lh.Engines(ns).Create(ctx, e, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	ef := &longhorn.EngineFrontend{
		ObjectMeta: meta("ef-1"),
		Spec: longhorn.EngineFrontendSpec{
			InstanceSpec: longhorn.InstanceSpec{VolumeName: "vol", NodeID: "node-a"},
			EngineName:   "e-1",
		},
		Status: longhorn.EngineFrontendStatus{
			ActivePath: "10.0.0.2:20001",
			Paths: []longhorn.EngineFrontendNvmeTCPPath{
				{TargetIP: "10.0.0.1", TargetPort: 20001, EngineName: "e-old"},
				{TargetIP: "10.0.0.2", TargetPort: 20001, EngineName: "e-1"},
			},
		},
	}
	if _, err := lh.EngineFrontends(ns).Create(ctx, ef, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	snapshot := &longhorn.Snapshot{ObjectMeta: meta("snap-1"), Spec: longhorn.SnapshotSpec{Volume: "vol"}}
	if _, err := lh.Snapshots(ns).Create(ctx, snapshot, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := lh.ShareManagers(ns).Create(ctx, &longhorn.ShareManager{ObjectMeta: meta("vol")}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	pod := &corev1.Pod{ObjectMeta: meta(types.GetShareManagerPodNameFromShareManagerName("vol")), Spec: corev1.PodSpec{NodeName: "node-b"}}
	if _, err := kubeClient.CoreV1().Pods(ns).Create(ctx, pod, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	ds := datastore.NewDataStoreForGlobal(ns, lhClient, kubeClient, extensionsClient, informerFactories)
	stop := make(chan struct{})
	defer close(stop)
	informerFactories.LhInformerFactory.Start(stop)
	informerFactories.KubeInformerFactory.Start(stop)
	informerFactories.LhInformerFactory.WaitForCacheSync(stop)
	informerFactories.KubeInformerFactory.WaitForCacheSync(stop)

	graph, err := NewVolumeManager("test-node", ds, util.NewAtomicCounter(), nil).GetResourceGraph()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	id := func(kind, name string) string { return graphID(kind, ns, name) }
	edges := map[[3]string]map[string]any{}
	for _, rel := range graph.Relationships {
		edges[[3]string{rel.Source, rel.Target, rel.Type}] = rel.Attributes
	}
	connects := func(source, target string) map[string]any {
		attributes, ok := edges[[3]string{source, target, GraphRelConnectsTo}]
		if !ok {
			t.Fatalf("missing connectsTo edge %v -> %v", source, target)
		}
		return attributes
	}

	if got := connects(id(GraphKindEngine, "e-1"), id(GraphKindReplica, "r-rw")); got["desired"] != true || got["observed"] != true || got["mode"] != "RW" {
		t.Errorf("unexpected engine to RW replica attributes: %v", got)
	}
	if got := connects(id(GraphKindEngine, "e-1"), id(GraphKindReplica, "r-desired")); got["desired"] != true || got["observed"] != false {
		t.Errorf("unexpected engine to desired-only replica attributes: %v", got)
	}
	if got := connects(id(GraphKindEngine, "e-stopped"), id(GraphKindReplica, "r-stopped")); got["observed"] != false {
		t.Errorf("stale mode map of a stopped engine must not be observed: %v", got)
	}
	if got := connects(id(GraphKindEngineFrontend, "ef-1"), id(GraphKindEngine, "e-1")); got["desired"] != true || got["observed"] != true {
		t.Errorf("unexpected frontend to engine attributes: %v", got)
	}
	if _, ok := edges[[3]string{id(GraphKindShareManager, "vol"), id(GraphKindNode, "node-b"), GraphRelPlacedOn}]; !ok {
		t.Error("share manager placement must come from its pod")
	}
	if _, ok := edges[[3]string{id(GraphKindVolume, "vol"), id(GraphKindSnapshot, "snap-1"), GraphRelOwns}]; !ok {
		t.Error("volume must own its snapshot")
	}
	for _, rel := range graph.Relationships {
		if rel.Target == "" || rel.Source == "" {
			t.Errorf("dangling relationship: %+v", rel)
		}
	}
	for _, resource := range graph.Resources {
		if resource.ID == id(GraphKindVolume, "vol") && resource.Attributes["snapshotCount"] != 1 {
			t.Errorf("unexpected snapshot count: %v", resource.Attributes["snapshotCount"])
		}
	}
}
