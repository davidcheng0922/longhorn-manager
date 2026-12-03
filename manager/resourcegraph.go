package manager

import (
	"fmt"
	"sort"
	"time"

	"github.com/cockroachdb/errors"

	"k8s.io/apimachinery/pkg/labels"

	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"github.com/longhorn/longhorn-manager/types"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

const (
	GraphKindNode                       = "Node"
	GraphKindDisk                       = "Disk"
	GraphKindVolume                     = "Volume"
	GraphKindEngine                     = "Engine"
	GraphKindEngineFrontend             = "EngineFrontend"
	GraphKindReplica                    = "Replica"
	GraphKindBackingImage               = "BackingImage"
	GraphKindShareManager               = "ShareManager"
	GraphKindVolumeAttachment           = "VolumeAttachment"
	GraphKindKubernetesVolumeAttachment = "KubernetesVolumeAttachment"
	GraphKindSnapshot                   = "Snapshot"

	GraphRelOwns        = "owns"
	GraphRelPlacedOn    = "placedOn"
	GraphRelScheduledOn = "scheduledOn"
	GraphRelStoredOn    = "storedOn"
	GraphRelContains    = "contains"
	GraphRelAttachedTo  = "attachedTo"
	GraphRelTargetsNode = "targetsNode"
	GraphRelReferences  = "references"
	GraphRelConnectsTo  = "connectsTo"
	GraphRelDependsOn   = "dependsOn"
)

type GraphResource struct {
	ID         string         `json:"id"`
	Kind       string         `json:"kind"`
	Name       string         `json:"name"`
	Attributes map[string]any `json:"attributes,omitempty"`
}

type GraphRelationship struct {
	Source     string         `json:"source"`
	Target     string         `json:"target"`
	Type       string         `json:"type"`
	Attributes map[string]any `json:"attributes,omitempty"`
}

type ResourceGraph struct {
	Resources     []GraphResource
	Relationships []GraphRelationship
	GeneratedAt   time.Time
}

// graphBuilder skips relationships whose endpoints were not collected, so the
// graph never contains dangling references. An unresolved lookup yields an
// empty ID, which is skipped the same way.
type graphBuilder struct {
	resources     map[string]GraphResource
	relationships []GraphRelationship
}

func graphID(kind, namespace, name string) string {
	return fmt.Sprintf("%s/%s/%s", kind, namespace, name)
}

func (b *graphBuilder) addResource(id, kind, name string, attributes map[string]any) {
	b.resources[id] = GraphResource{ID: id, Kind: kind, Name: name, Attributes: attributes}
}

func (b *graphBuilder) addRelationship(source, target, relType string, attributes map[string]any) {
	if _, ok := b.resources[source]; !ok {
		return
	}
	if _, ok := b.resources[target]; !ok {
		return
	}
	b.relationships = append(b.relationships, GraphRelationship{Source: source, Target: target, Type: relType, Attributes: attributes})
}

// GetResourceGraph builds the cluster resource topology from the informer
// caches on demand. Cache reads are not an atomic snapshot; the graph is a
// best-effort view.
func (m *VolumeManager) GetResourceGraph() (*ResourceGraph, error) {
	// Non-nil slices so empty lists are encoded as [] rather than null.
	b := &graphBuilder{resources: map[string]GraphResource{}, relationships: []GraphRelationship{}}

	nodes, err := m.ds.ListNodesRO()
	if err != nil {
		return nil, errors.Wrap(err, "failed to list nodes")
	}
	volumes, err := m.ds.ListVolumesRO()
	if err != nil {
		return nil, errors.Wrap(err, "failed to list volumes")
	}
	engines, err := m.ds.ListEnginesRO()
	if err != nil {
		return nil, errors.Wrap(err, "failed to list engines")
	}
	engineFrontends, err := m.ds.ListEngineFrontends()
	if err != nil {
		return nil, errors.Wrap(err, "failed to list engine frontends")
	}
	replicas, err := m.ds.ListReplicasRO()
	if err != nil {
		return nil, errors.Wrap(err, "failed to list replicas")
	}
	backingImages, err := m.ds.ListBackingImagesRO()
	if err != nil {
		return nil, errors.Wrap(err, "failed to list backing images")
	}
	shareManagers, err := m.ds.ListShareManagersRO()
	if err != nil {
		return nil, errors.Wrap(err, "failed to list share managers")
	}
	lhVolumeAttachments, err := m.ds.ListLHVolumeAttachmentsRO()
	if err != nil {
		return nil, errors.Wrap(err, "failed to list Longhorn volume attachments")
	}
	k8sVolumeAttachments, err := m.ds.ListVolumeAttachmentsRO()
	if err != nil {
		return nil, errors.Wrap(err, "failed to list Kubernetes volume attachments")
	}
	snapshots, err := m.ds.ListSnapshotsRO(labels.Everything())
	if err != nil {
		return nil, errors.Wrap(err, "failed to list snapshots")
	}

	nodeIDs := map[string]string{}
	diskIDsByUUID := map[string]string{}
	for _, node := range nodes {
		nodeID := graphID(GraphKindNode, node.Namespace, node.Name)
		nodeIDs[node.Name] = nodeID
		b.addResource(nodeID, GraphKindNode, node.Name, map[string]any{
			"ready":           string(types.GetCondition(node.Status.Conditions, longhorn.NodeConditionTypeReady).Status),
			"schedulable":     string(types.GetCondition(node.Status.Conditions, longhorn.NodeConditionTypeSchedulable).Status),
			"allowScheduling": node.Spec.AllowScheduling,
		})
		for diskName, diskStatus := range node.Status.DiskStatus {
			if diskStatus == nil || diskStatus.DiskUUID == "" {
				continue
			}
			diskSpec := node.Spec.Disks[diskName]
			diskID := graphID(GraphKindDisk, node.Name, diskStatus.DiskUUID)
			diskIDsByUUID[diskStatus.DiskUUID] = diskID
			b.addResource(diskID, GraphKindDisk, diskName, map[string]any{
				"nodeID":           node.Name,
				"diskUUID":         diskStatus.DiskUUID,
				"type":             string(diskStatus.Type),
				"path":             diskStatus.DiskPath,
				"ready":            string(types.GetCondition(diskStatus.Conditions, longhorn.DiskConditionTypeReady).Status),
				"allowScheduling":  diskSpec.AllowScheduling,
				"storageAvailable": diskStatus.StorageAvailable,
				"storageMaximum":   diskStatus.StorageMaximum,
				"storageScheduled": diskStatus.StorageScheduled,
				"storageReserved":  diskSpec.StorageReserved,
			})
			b.addRelationship(nodeID, diskID, GraphRelContains, nil)
		}
	}

	snapshotCounts := map[string]int{}
	for _, snapshot := range snapshots {
		snapshotCounts[snapshot.Spec.Volume]++
	}

	volumeIDs := map[string]string{}
	volumeIDsByPV := map[string]string{}
	for _, v := range volumes {
		volumeID := graphID(GraphKindVolume, v.Namespace, v.Name)
		volumeIDs[v.Name] = volumeID
		if v.Status.KubernetesStatus.PVName != "" {
			volumeIDsByPV[v.Status.KubernetesStatus.PVName] = volumeID
		}

		attributes := map[string]any{
			"dataEngine":       string(v.Spec.DataEngine),
			"state":            string(v.Status.State),
			"robustness":       string(v.Status.Robustness),
			"size":             v.Spec.Size,
			"numberOfReplicas": v.Spec.NumberOfReplicas,
			"accessMode":       string(v.Spec.AccessMode),
			"frontend":         string(v.Spec.Frontend),
			"currentNodeID":    v.Status.CurrentNodeID,
			"pvName":           v.Status.KubernetesStatus.PVName,
			"pvcName":          v.Status.KubernetesStatus.PVCName,
			"pvcNamespace":     v.Status.KubernetesStatus.Namespace,
			// LastPVCRefAt is set once the PVC is gone, so the PVC fields are historical.
			"pvcHistorical": v.Status.KubernetesStatus.LastPVCRefAt != "",
			// Pods using the volume, maintained by the Kubernetes pod controller.
			// LastPodRefAt is set once no pod uses it, so the workloads are historical.
			"workloads":           v.Status.KubernetesStatus.WorkloadsStatus,
			"workloadsHistorical": v.Status.KubernetesStatus.LastPodRefAt != "",
			"snapshotCount":       snapshotCounts[v.Name],
			"shareEndpoint":       v.Status.ShareEndpoint,
		}
		// An unknown backup count must not be shown as zero.
		backups, err := m.ds.ListBackupsWithBackupTargetAndBackupVolumeRO(v.Spec.BackupTargetName, v.Name)
		if err == nil {
			attributes["backupCount"] = len(backups)
		} else if !apierrors.IsNotFound(err) {
			return nil, errors.Wrapf(err, "failed to list backups for volume %v", v.Name)
		}
		b.addResource(volumeID, GraphKindVolume, v.Name, attributes)
		b.addRelationship(volumeID, nodeIDs[v.Status.CurrentNodeID], GraphRelAttachedTo, nil)
	}

	for _, snapshot := range snapshots {
		snapshotID := graphID(GraphKindSnapshot, snapshot.Namespace, snapshot.Name)
		b.addResource(snapshotID, GraphKindSnapshot, snapshot.Name, map[string]any{
			"volumeName":   snapshot.Spec.Volume,
			"creationTime": snapshot.Status.CreationTime,
			"size":         snapshot.Status.Size,
			"parent":       snapshot.Status.Parent,
			"readyToUse":   snapshot.Status.ReadyToUse,
			"markRemoved":  snapshot.Status.MarkRemoved,
			"userCreated":  snapshot.Status.UserCreated,
			"error":        snapshot.Status.Error,
		})
		b.addRelationship(volumeIDs[snapshot.Spec.Volume], snapshotID, GraphRelOwns, nil)
	}

	for _, bi := range backingImages {
		biID := graphID(GraphKindBackingImage, bi.Namespace, bi.Name)
		b.addResource(biID, GraphKindBackingImage, bi.Name, map[string]any{
			"dataEngine": string(bi.Spec.DataEngine),
			"size":       bi.Status.Size,
		})
		for diskUUID, fileStatus := range bi.Status.DiskFileStatusMap {
			if fileStatus == nil {
				continue
			}
			b.addRelationship(biID, diskIDsByUUID[diskUUID], GraphRelStoredOn, map[string]any{
				"state": string(fileStatus.State),
			})
		}
	}

	replicaIDs := map[string]string{}
	for _, r := range replicas {
		replicaID := graphID(GraphKindReplica, r.Namespace, r.Name)
		replicaIDs[r.Name] = replicaID
		b.addResource(replicaID, GraphKindReplica, r.Name, map[string]any{
			"volumeName":  r.Spec.VolumeName,
			"dataEngine":  string(r.Spec.DataEngine),
			"state":       string(r.Status.CurrentState),
			"nodeID":      r.Spec.NodeID,
			"diskID":      r.Spec.DiskID,
			"active":      r.Spec.Active,
			"failed":      r.Spec.FailedAt != "",
			"unscheduled": r.Spec.NodeID == "" || r.Spec.DiskID == "",
		})
		b.addRelationship(volumeIDs[r.Spec.VolumeName], replicaID, GraphRelOwns, nil)
		b.addRelationship(replicaID, nodeIDs[r.Spec.NodeID], GraphRelScheduledOn, nil)
		b.addRelationship(replicaID, diskIDsByUUID[r.Spec.DiskID], GraphRelStoredOn, nil)
		if r.Spec.BackingImage != "" {
			b.addRelationship(replicaID, graphID(GraphKindBackingImage, r.Namespace, r.Spec.BackingImage), GraphRelDependsOn, nil)
		}
	}

	engineIDs := map[string]string{}
	for _, e := range engines {
		engineID := graphID(GraphKindEngine, e.Namespace, e.Name)
		engineIDs[e.Name] = engineID
		b.addResource(engineID, GraphKindEngine, e.Name, map[string]any{
			"volumeName": e.Spec.VolumeName,
			"dataEngine": string(e.Spec.DataEngine),
			"state":      string(e.Status.CurrentState),
			"nodeID":     e.Spec.NodeID,
			"active":     e.Spec.Active,
			"endpoint":   e.Status.Endpoint,
		})
		b.addRelationship(volumeIDs[e.Spec.VolumeName], engineID, GraphRelOwns, nil)
		b.addRelationship(engineID, nodeIDs[e.Spec.NodeID], GraphRelPlacedOn, nil)

		// Spec.ReplicaAddressMap is the desired set. Status.ReplicaModeMap is
		// reported by the data plane and only meaningful while the engine runs.
		// Status.CurrentReplicaAddressMap is a copy of spec, not an observation.
		modeMap := map[string]longhorn.ReplicaMode{}
		if e.Status.CurrentState == longhorn.InstanceStateRunning {
			modeMap = e.Status.ReplicaModeMap
		}
		replicaNames := map[string]struct{}{}
		for name := range e.Spec.ReplicaAddressMap {
			replicaNames[name] = struct{}{}
		}
		for name := range modeMap {
			replicaNames[name] = struct{}{}
		}
		for name := range replicaNames {
			_, desired := e.Spec.ReplicaAddressMap[name]
			mode, observed := modeMap[name]
			attributes := map[string]any{"desired": desired, "observed": observed}
			if observed {
				attributes["mode"] = string(mode)
			}
			b.addRelationship(engineID, replicaIDs[name], GraphRelConnectsTo, attributes)
		}
	}

	for _, ef := range engineFrontends {
		efID := graphID(GraphKindEngineFrontend, ef.Namespace, ef.Name)
		b.addResource(efID, GraphKindEngineFrontend, ef.Name, map[string]any{
			"volumeName": ef.Spec.VolumeName,
			"dataEngine": string(ef.Spec.DataEngine),
			"state":      string(ef.Status.CurrentState),
			"nodeID":     ef.Spec.NodeID,
			"active":     ef.Spec.Active,
			"endpoint":   ef.Status.Endpoint,
		})
		b.addRelationship(volumeIDs[ef.Spec.VolumeName], efID, GraphRelOwns, nil)
		b.addRelationship(efID, nodeIDs[ef.Spec.NodeID], GraphRelPlacedOn, nil)

		observedEngine := ""
		for _, path := range ef.Status.Paths {
			if ef.Status.ActivePath != "" && fmt.Sprintf("%s:%d", path.TargetIP, path.TargetPort) == ef.Status.ActivePath {
				observedEngine = path.EngineName
				break
			}
		}
		if ef.Spec.EngineName != "" {
			b.addRelationship(efID, engineIDs[ef.Spec.EngineName], GraphRelConnectsTo, map[string]any{
				"desired":  true,
				"observed": observedEngine == ef.Spec.EngineName,
			})
		}
		if observedEngine != "" && observedEngine != ef.Spec.EngineName {
			b.addRelationship(efID, engineIDs[observedEngine], GraphRelConnectsTo, map[string]any{
				"desired":  false,
				"observed": true,
			})
		}
	}

	for _, sm := range shareManagers {
		smID := graphID(GraphKindShareManager, sm.Namespace, sm.Name)
		// The share manager CR has no node field and Status.OwnerID may be an
		// interim owner, so the placement comes from the share manager pod.
		nodeID := ""
		pod, err := m.ds.GetPodRO(sm.Namespace, types.GetShareManagerPodNameFromShareManagerName(sm.Name))
		if err == nil && pod != nil {
			nodeID = pod.Spec.NodeName
		} else if err != nil && !apierrors.IsNotFound(err) {
			return nil, errors.Wrapf(err, "failed to get pod for share manager %v", sm.Name)
		}
		b.addResource(smID, GraphKindShareManager, sm.Name, map[string]any{
			"state":    string(sm.Status.State),
			"endpoint": sm.Status.Endpoint,
			"nodeID":   nodeID,
		})
		// The share manager is named after its volume.
		b.addRelationship(volumeIDs[sm.Name], smID, GraphRelOwns, nil)
		b.addRelationship(smID, nodeIDs[nodeID], GraphRelPlacedOn, nil)
	}

	for _, va := range lhVolumeAttachments {
		vaID := graphID(GraphKindVolumeAttachment, va.Namespace, va.Name)
		tickets := []map[string]any{}
		for _, ticket := range va.Spec.AttachmentTickets {
			if ticket == nil {
				continue
			}
			tickets = append(tickets, map[string]any{
				"id":        ticket.ID,
				"type":      string(ticket.Type),
				"nodeID":    ticket.NodeID,
				"satisfied": longhorn.IsAttachmentTicketSatisfied(ticket.ID, va),
			})
		}
		sort.Slice(tickets, func(i, j int) bool { return tickets[i]["id"].(string) < tickets[j]["id"].(string) })
		b.addResource(vaID, GraphKindVolumeAttachment, va.Name, map[string]any{
			"volumeName": va.Spec.Volume,
			"tickets":    tickets,
		})
		b.addRelationship(volumeIDs[va.Spec.Volume], vaID, GraphRelOwns, nil)
		for _, ticket := range tickets {
			b.addRelationship(vaID, nodeIDs[ticket["nodeID"].(string)], GraphRelTargetsNode, map[string]any{
				"ticketID":  ticket["id"],
				"satisfied": ticket["satisfied"],
			})
		}
	}

	for _, va := range k8sVolumeAttachments {
		if va.Spec.Attacher != types.LonghornDriverName || va.Spec.Source.PersistentVolumeName == nil {
			continue
		}
		pvName := *va.Spec.Source.PersistentVolumeName
		volumeID, ok := volumeIDsByPV[pvName]
		if !ok {
			continue
		}
		vaID := graphID(GraphKindKubernetesVolumeAttachment, "_", va.Name)
		b.addResource(vaID, GraphKindKubernetesVolumeAttachment, va.Name, map[string]any{
			"pvName":   pvName,
			"nodeName": va.Spec.NodeName,
			"attached": va.Status.Attached,
		})
		b.addRelationship(vaID, volumeID, GraphRelReferences, nil)
		b.addRelationship(vaID, nodeIDs[va.Spec.NodeName], GraphRelTargetsNode, nil)
	}

	return b.build(), nil
}

func (b *graphBuilder) build() *ResourceGraph {
	resources := make([]GraphResource, 0, len(b.resources))
	for _, resource := range b.resources {
		resources = append(resources, resource)
	}
	sort.Slice(resources, func(i, j int) bool { return resources[i].ID < resources[j].ID })

	relationships := b.relationships
	sort.SliceStable(relationships, func(i, j int) bool {
		if relationships[i].Source != relationships[j].Source {
			return relationships[i].Source < relationships[j].Source
		}
		if relationships[i].Target != relationships[j].Target {
			return relationships[i].Target < relationships[j].Target
		}
		return relationships[i].Type < relationships[j].Type
	})

	return &ResourceGraph{
		Resources:     resources,
		Relationships: relationships,
		GeneratedAt:   time.Now().UTC(),
	}
}
