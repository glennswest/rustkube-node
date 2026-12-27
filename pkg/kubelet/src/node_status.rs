//! Node status reporting.
//!
//! Reports node capacity, allocatable resources, and conditions.
//! Sends heartbeats via Lease objects in kube-node-lease.

use retry::RetryExt;
use serde_json::{json, Value};
use tracing::info;

/// API client for node status reporting.
/// Parse `key=value,key=value` into pairs, the way `--node-labels` is spelled.
///
/// An entry with no `=` is skipped rather than treated as an empty value: a
/// label with an empty value is a legitimate thing to want, and silently
/// creating one from a typo is worse than ignoring the typo.
pub fn parse_key_values(spec: &str) -> Vec<(String, String)> {
    spec.split(',')
        .map(str::trim)
        .filter(|p| !p.is_empty())
        .filter_map(|p| p.split_once('='))
        .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
        .collect()
}

/// Parse `--register-with-taints`: `key=value:Effect` or `key:Effect`.
///
/// A taint with no value is normal — `node.cilium.io/agent-not-ready:NoSchedule`
/// carries meaning in the key alone — so the value half is optional and the
/// effect is not.
///
/// An unparseable entry is **dropped with the reason logged**, not defaulted.
/// A taint that silently becomes something else is worse than no taint: the
/// point of registering tainted is to keep workloads off, and a wrong effect
/// (`NoSchedule` where `NoExecute` was meant) fails in the direction of
/// running things that should not run.
pub fn parse_taints(spec: &str) -> Vec<Value> {
    let mut out = Vec::new();
    for part in spec.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        let Some((lhs, effect)) = part.rsplit_once(':') else {
            tracing::warn!("ignoring taint {part:?}: no :Effect");
            continue;
        };
        if !matches!(effect, "NoSchedule" | "PreferNoSchedule" | "NoExecute") {
            tracing::warn!(
                "ignoring taint {part:?}: {effect:?} is not NoSchedule, \
                 PreferNoSchedule or NoExecute"
            );
            continue;
        }
        let (key, value) = match lhs.split_once('=') {
            Some((k, v)) => (k, Some(v)),
            None => (lhs, None),
        };
        if key.is_empty() {
            tracing::warn!("ignoring taint {part:?}: empty key");
            continue;
        }
        let mut t = json!({ "key": key, "effect": effect });
        if let Some(v) = value {
            t["value"] = Value::String(v.to_string());
        }
        out.push(t);
    }
    out
}

/// Upstream's default `--max-pods`. stormcos sets its own (250, rustkube#205).
pub const DEFAULT_MAX_PODS: u32 = 110;

/// What a status PUT did, for the one case the caller must tell apart.
///
/// `NodeGone` is a 404 from the `/status` subresource: the Node object this
/// kubelet is reporting for is not there. It is separated from the error path
/// because it is repairable — see `heartbeat()`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StatusUpdate {
    Updated,
    NodeGone,
}

pub struct NodeReporter {
    api_url: String,
    node_name: String,
    /// Pod CIDR assigned to this node, written to `spec.podCIDR` when set.
    pod_cidr: Option<String>,
    /// Container runtime version string (e.g. `cri-o://1.32.0`) for nodeInfo.
    runtime_version: String,
    /// Kubelet server port, reported in daemonEndpoints.kubeletEndpoint.
    kubelet_port: u16,
    /// Pods this node takes (`--max-pods`, #165): capacity and allocatable
    /// `pods`, which the scheduler holds a node to.
    max_pods: u32,
    /// `--system-reserved` + `--kube-reserved` (#24): taken off allocatable.
    reserved: Reserved,
    /// Extra labels applied at registration (`--node-labels`).
    labels: Vec<(String, String)>,
    /// Annotations applied at registration (`--node-annotations`).
    annotations: Vec<(String, String)>,
    /// Taints applied at registration (`--register-with-taints`).
    ///
    /// **This is how a node keeps workloads off itself until it can carry
    /// them.** A node with no pod network is Ready by every measure the
    /// kubelet can take — the runtime answers, the disk is fine — and pods
    /// scheduled onto it get no address. Registering tainted inverts that: the
    /// node is unusable until something removes the taint, and the component
    /// that removes it is the one that made the node usable. Cilium is built
    /// around exactly this (`node.cilium.io/agent-not-ready`).
    ///
    /// Applied **only at creation**. A taint removed by an operator or by
    /// Cilium must not come back on the next kubelet restart, or the node
    /// oscillates and nothing can ever be scheduled.
    taints: Vec<Value>,
    /// Whether this node can start a VM (#65), asked each status pass. `None`
    /// on a node that runs no VMs at all (no stormpump engine): it says nothing
    /// about KVM either way.
    kvm: Option<KvmProbe>,
    /// The KVM labels last written to the Node, so they are patched only when
    /// they change.
    kvm_labelled: std::sync::Mutex<Option<bool>>,
    /// How many RDMA verbs devices this node has (#348), asked each status
    /// pass. `None` on a node whose runtime cannot give them to a container.
    rdma: Option<RdmaProbe>,
    /// What this node can give real-time pods (#430), asked each status
    /// pass. `None` on a node whose runtime is not stormpump.
    realtime: Option<RealtimeProbe>,
    /// The real-time labels last written, so they are patched on change only.
    realtime_labelled: std::sync::Mutex<Option<serde_json::Map<String, Value>>>,
    client: reqwest::Client,
}

/// Asks what the node can give real-time pods; [`crate::realtime::NodeFacts::read`]
/// outside tests.
pub type RealtimeProbe = std::sync::Arc<dyn Fn() -> crate::realtime::NodeFacts + Send + Sync>;

/// Asks how many RDMA verbs units the node has now; [`crate::rdma::units_now`]
/// outside tests.
pub type RdmaProbe = std::sync::Arc<dyn Fn() -> u32 + Send + Sync>;

/// Asks whether KVM is usable now; [`kvm_available`] outside tests.
pub type KvmProbe = std::sync::Arc<dyn Fn() -> bool + Send + Sync>;

/// The extended resource KubeVirt's device plugin publishes for KVM, and the
/// amount it publishes (`1k`): a VM-capable node, as anything that already
/// knows KubeVirt reads it (#65).
pub const KVM_RESOURCE: &str = "devices.kubevirt.io/kvm";
pub const KVM_QUANTITY: &str = "1k";
/// The labels a VM-capable node carries (#65): ours, and the one KubeVirt's
/// virt-handler writes.
pub const KVM_LABEL: &str = "storm.io/kvm";
pub const SCHEDULABLE_LABEL: &str = "kubevirt.io/schedulable";

/// Whether this node can start a VM: the kernel has a KVM device (#65).
///
/// The kubelet's own container has no /dev/kvm on stormcos (the engine starts
/// the hypervisor in the node's mount view, not the kubelet's), so the
/// kernel's own record comes first: `/sys/class/misc/kvm` is there exactly
/// while kvm_intel or kvm_amd has registered the device. Otherwise a /dev/kvm
/// the kubelet can open read-write, its own or the host's under /hostroot.
pub fn kvm_available() -> bool {
    if std::path::Path::new("/sys/class/misc/kvm/dev").exists() {
        return true;
    }
    ["/dev/kvm", "/hostroot/dev/kvm"]
        .iter()
        .any(|p| std::fs::OpenOptions::new().read(true).write(true).open(p).is_ok())
}

/// The label merge patch for KVM `on` or off: off removes `storm.io/kvm` and
/// says `kubevirt.io/schedulable: "false"`, as virt-handler does.
pub fn kvm_labels_patch(on: bool) -> Value {
    json!({ "metadata": { "labels": {
        KVM_LABEL: if on { json!("true") } else { Value::Null },
        SCHEDULABLE_LABEL: if on { "true" } else { "false" },
    }}})
}

impl NodeReporter {
    pub fn new(api_url: &str, node_name: &str) -> Self {
        Self::with_pod_cidr(api_url, node_name, None)
    }

    pub fn with_pod_cidr(api_url: &str, node_name: &str, pod_cidr: Option<String>) -> Self {
        Self {
            api_url: api_url.trim_end_matches('/').to_string(),
            node_name: node_name.to_string(),
            pod_cidr,
            runtime_version: "cri-o://unknown".to_string(),
            kubelet_port: 10250,
            max_pods: DEFAULT_MAX_PODS,
            reserved: Reserved::default(),
            labels: Vec::new(),
            annotations: Vec::new(),
            taints: Vec::new(),
            kvm: None,
            kvm_labelled: std::sync::Mutex::new(None),
            rdma: None,
            realtime: None,
            realtime_labelled: std::sync::Mutex::new(None),
            client: reqwest::Client::new(),
        }
    }

    /// Set the container runtime version reported in nodeInfo.
    pub fn with_runtime_version(mut self, v: String) -> Self {
        if !v.is_empty() {
            self.runtime_version = v;
        }
        self
    }

    /// Set the kubelet server port reported in daemonEndpoints.
    /// Labels, annotations and taints to register with.
    pub fn with_registration(
        mut self,
        labels: Vec<(String, String)>,
        annotations: Vec<(String, String)>,
        taints: Vec<Value>,
    ) -> Self {
        self.labels = labels;
        self.annotations = annotations;
        self.taints = taints;
        self
    }

    /// The node's Pod capacity (#165).
    pub fn with_max_pods(mut self, max_pods: u32) -> Self {
        self.max_pods = max_pods;
        self
    }

    /// What `--system-reserved` and `--kube-reserved` hold back (#24), summed.
    pub fn with_reserved(mut self, reserved: Reserved) -> Self {
        self.reserved = reserved;
        self
    }

    /// This node runs VMs (#65): report whether KVM is usable, asked through
    /// `probe` on each status pass.
    pub fn with_kvm(mut self, probe: KvmProbe) -> Self {
        self.kvm = Some(probe);
        self
    }

    /// This node's runtime can give a container its RDMA verbs devices
    /// (#348): advertise `rdma.storm.io/hca`, counted through `probe` on each
    /// status pass.
    pub fn with_rdma(mut self, probe: RdmaProbe) -> Self {
        self.rdma = Some(probe);
        self
    }

    /// This node's runtime runs real-time pods (#430): advertise its isolated
    /// cores as `stormpump.io/isolated-cores` and label what it can give.
    pub fn with_realtime(mut self, probe: RealtimeProbe) -> Self {
        self.realtime = Some(probe);
        self
    }

    pub fn with_kubelet_port(mut self, port: u16) -> Self {
        self.kubelet_port = port;
        self
    }

    /// Use a specific (e.g. authenticated HTTPS) client for apiserver calls.
    pub fn with_client(mut self, client: reqwest::Client) -> Self {
        self.client = client;
        self
    }

    /// The Node object metadata (name + labels) reported to the API server.
    fn node_metadata(&self) -> Value {
        let mut labels = json!({
            "kubernetes.io/hostname": &self.node_name,
            "kubernetes.io/os": go_os(),
            "kubernetes.io/arch": go_arch(),
            "node.kubernetes.io/instance-type": "rustkube"
        });
        if let Some(m) = labels.as_object_mut() {
            if let Some(probe) = &self.kvm {
                if let Some(l) = kvm_labels_patch(probe())["metadata"]["labels"].as_object() {
                    m.extend(l.iter().filter(|(_, v)| !v.is_null()).map(|(k, v)| (k.clone(), v.clone())));
                }
            }
            if let Some(probe) = &self.realtime {
                m.extend(probe().labels());
            }
            for (k, v) in &self.labels {
                m.insert(k.clone(), Value::String(v.clone()));
            }
        }
        let mut meta = json!({ "name": &self.node_name, "labels": labels });
        if !self.annotations.is_empty() {
            let mut ann = serde_json::Map::new();
            for (k, v) in &self.annotations {
                ann.insert(k.clone(), Value::String(v.clone()));
            }
            meta["annotations"] = Value::Object(ann);
        }
        meta
    }

    /// The Node spec (podCIDR/podCIDRs when configured).
    fn node_spec(&self) -> Value {
        let mut spec = match &self.pod_cidr {
            Some(cidr) => json!({ "podCIDR": cidr, "podCIDRs": [cidr] }),
            None => json!({}),
        };
        if !self.taints.is_empty() {
            spec["taints"] = Value::Array(self.taints.clone());
        }
        spec
    }

    /// Register this node with the API server. Creates the Node via POST; if it
    /// already exists (409) the status subresource is updated so the node still
    /// reports Ready on a kubelet restart.
    pub async fn register(&self) -> anyhow::Result<()> {
        let node = json!({
            "apiVersion": "v1",
            "kind": "Node",
            "metadata": self.node_metadata(),
            "spec": self.node_spec(),
            // Fresh node: no existing conditions to preserve.
            "status": self.build_status(&[])
        });

        let resp = self
            .client
            .post(format!("{}/api/v1/nodes", self.api_url))
            .json(&node)
            .send_repeatable(retry::Policy::API)
            .await?;

        let code = resp.status().as_u16();
        if resp.status().is_success() {
            info!("Node {} registered", self.node_name);
            Ok(())
        } else if code == 409 {
            // Already exists — refresh status so we report Ready immediately.
            info!("Node {} already exists, updating status", self.node_name);
            self.update_node_status().await?;
            Ok(())
        } else {
            let body = resp.text().await.unwrap_or_default();
            anyhow::bail!("Failed to register node: {body}");
        }
    }

    /// GET the node's current status conditions, so a heartbeat can merge its
    /// own conditions in without wiping ones set by other components
    /// (rustkube-node#29), and the boot id the object last recorded (#239).
    /// An empty list and no boot id if the node/status can't be read — a
    /// heartbeat then just re-asserts the kubelet-owned conditions.
    async fn current_status(&self) -> (Vec<Value>, Option<String>) {
        let url = format!("{}/api/v1/nodes/{}", self.api_url, self.node_name);
        let node = match self.client.get(&url).send_retrying(retry::Policy::API).await {
            Ok(resp) if resp.status().is_success() => resp.json::<Value>().await.unwrap_or_default(),
            _ => Value::Null,
        };
        let conditions = node["status"]["conditions"].as_array().cloned().unwrap_or_default();
        let boot_id = node["status"]["nodeInfo"]["bootID"].as_str().filter(|b| !b.is_empty()).map(str::to_string);
        (conditions, boot_id)
    }

    /// Upstream's `Rebooted` Warning on the Node, written once per reboot
    /// (the status write that carries the new boot id is the once).
    async fn record_reboot(&self, boot_id: &str) {
        let now = chrono::Utc::now();
        let event = json!({
            "apiVersion": "v1",
            "kind": "Event",
            "metadata": {
                "name": format!("{}.{:x}", self.node_name, now.timestamp_nanos_opt().unwrap_or_default()),
                "namespace": "default"
            },
            "involvedObject": {"apiVersion": "v1", "kind": "Node", "name": &self.node_name, "uid": &self.node_name},
            "reason": "Rebooted",
            "message": format!("Node {} has been rebooted, boot id: {boot_id}", self.node_name),
            "type": "Warning",
            "source": {"component": "kubelet", "host": &self.node_name},
            "count": 1,
            "firstTimestamp": now.format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            "lastTimestamp": now.format("%Y-%m-%dT%H:%M:%SZ").to_string(),
        });
        let url = format!("{}/api/v1/namespaces/default/events", self.api_url);
        match self.client.post(&url).json(&event).send_repeatable(retry::Policy::API).await {
            Ok(r) if r.status().is_success() => {}
            Ok(r) => tracing::warn!(status = %r.status(), "Rebooted event not written"),
            Err(e) => tracing::warn!("Rebooted event not written: {e}"),
        }
    }

    /// PUT the node status via the `/status` subresource (preserves metadata/spec).
    ///
    /// A 404 comes back as [`StatusUpdate::NodeGone`] rather than as an error,
    /// because it is the one status failure with a repair: the object the PUT
    /// addresses does not exist, and re-creating it is what fixes that. Every
    /// other failure is an error, since retrying the same PUT is the right
    /// response to a busy or unreachable apiserver.
    async fn put_node_status(&self) -> anyhow::Result<StatusUpdate> {
        let (existing, recorded_boot) = self.current_status().await;
        // A boot id other than this boot's: the node rebooted since the object
        // last heard from it (#239). This write says NotReady and carries the
        // new boot id, so the next pass (the boot ids now agree) flips Ready
        // back with a fresh transition time: the reboot shows in the Ready
        // condition rather than leaving it from before.
        let boot_id = first_value(&BOOT_ID_FILES);
        let rebooted = recorded_boot.filter(|old| !boot_id.is_empty() && *old != boot_id);
        let not_ready = rebooted
            .as_ref()
            .map(|old| format!("node rebooted (boot id {old} -> {boot_id}); Ready on the next status update"));
        let node_update = json!({
            "apiVersion": "v1",
            "kind": "Node",
            "metadata": { "name": &self.node_name },
            "status": self.status_with(&existing, not_ready.as_deref())
        });

        let resp = self
            .client
            .put(format!("{}/api/v1/nodes/{}/status", self.api_url, self.node_name))
            .json(&node_update)
            .send_retrying(retry::Policy::API)
            .await?;

        if resp.status().is_success() {
            if rebooted.is_some() {
                info!(boot_id = %boot_id, "node rebooted: NotReady until the next status update");
                self.record_reboot(&boot_id).await;
            }
            return Ok(StatusUpdate::Updated);
        }
        if resp.status().as_u16() == 404 {
            return Ok(StatusUpdate::NodeGone);
        }
        let body = resp.text().await.unwrap_or_default();
        anyhow::bail!("Failed to update node status: {body}");
    }

    /// PUT the node status, treating a missing Node as an error.
    ///
    /// The registration path uses this: it has just been told by a 409 that the
    /// object exists, so a 404 from the very next call is a genuine failure and
    /// not something to re-register around (that would loop).
    async fn update_node_status(&self) -> anyhow::Result<()> {
        match self.put_node_status().await? {
            StatusUpdate::Updated => Ok(()),
            StatusUpdate::NodeGone => {
                anyhow::bail!("Failed to update node status: node {} not found", self.node_name)
            }
        }
    }

    /// Send a heartbeat via Lease object.
    ///
    /// `Ok(true)` when the apiserver accepted the Lease: the node has been
    /// heard from, which is what lets it keep answering guest metadata from
    /// its cache (#156).
    pub async fn heartbeat(&self) -> anyhow::Result<bool> {
        let now = chrono::Utc::now();
        let lease = json!({
            "apiVersion": "coordination.k8s.io/v1",
            "kind": "Lease",
            "metadata": {
                "name": &self.node_name,
                "namespace": "kube-node-lease"
            },
            "spec": {
                "holderIdentity": &self.node_name,
                "leaseDurationSeconds": 40,
                "renewTime": now.format("%Y-%m-%dT%H:%M:%S%.6fZ").to_string(),
                "acquireTime": now.format("%Y-%m-%dT%H:%M:%S%.6fZ").to_string()
            }
        });

        // Try update first, then create
        let path = format!(
            "{}/apis/coordination.k8s.io/v1/namespaces/kube-node-lease/leases/{}",
            self.api_url, self.node_name
        );

        let resp = self.client.put(&path).json(&lease).send_retrying(retry::Policy::API).await;
        let renewed = match resp {
            Ok(r) if r.status().is_success() => true,
            _ => {
                // Create it
                let create_path = format!(
                    "{}/apis/coordination.k8s.io/v1/namespaces/kube-node-lease/leases",
                    self.api_url
                );
                matches!(
                    self.client.post(&create_path).json(&lease).send_repeatable(retry::Policy::API).await,
                    Ok(r) if r.status().is_success()
                )
            }
        };

        // Refresh node status conditions via the /status subresource so that
        // metadata (labels) and spec (podCIDR) are preserved across heartbeats.
        //
        // A 404 here means the Node object is gone out from under a running
        // kubelet — an admin `kubectl delete node`, node GC, an etcd restore
        // that rolled the object back. Retrying the same PUT can never succeed,
        // so without the re-register below the node stays absent until someone
        // restarts the kubelet (rustkube-node#31). Re-registering is what
        // upstream does, and it is the only step needed: `register()` POSTs the
        // Node with metadata, spec and a fresh status, so the next heartbeat
        // finds an object to update again.
        match self.put_node_status().await {
            Ok(StatusUpdate::Updated) => {}
            Ok(StatusUpdate::NodeGone) => {
                tracing::warn!(
                    "Heartbeat: node {} no longer exists in the API — re-registering",
                    self.node_name
                );
                if let Err(e) = self.register().await {
                    tracing::warn!("Heartbeat: re-registration failed: {e}");
                }
            }
            Err(e) => tracing::warn!("Heartbeat: node status update failed: {e}"),
        }
        self.sync_kvm_labels().await;
        self.sync_realtime_labels().await;

        Ok(renewed)
    }

    /// Write the KVM labels (#65) when they differ from what was last written:
    /// at the first heartbeat (registration labels only a node it creates),
    /// and whenever KVM comes or goes. A failed patch is tried again on the
    /// next heartbeat.
    async fn sync_kvm_labels(&self) {
        let Some(probe) = &self.kvm else { return };
        let on = probe();
        if *self.kvm_labelled.lock().unwrap() == Some(on) {
            return;
        }
        let url = format!("{}/api/v1/nodes/{}", self.api_url, self.node_name);
        match self
            .client
            .patch(&url)
            .header("content-type", "application/merge-patch+json")
            .json(&kvm_labels_patch(on))
            .send_retrying(retry::Policy::API)
            .await
        {
            Ok(r) if r.status().is_success() => {
                info!(kvm = on, "node KVM labels written");
                *self.kvm_labelled.lock().unwrap() = Some(on);
            }
            Ok(r) => tracing::warn!(status = %r.status(), "node KVM labels not written"),
            Err(e) => tracing::warn!("node KVM labels not written: {e}"),
        }
    }

    /// Write the real-time labels (#430) when they differ from what was last
    /// written, as the KVM ones. A failed patch is tried at the next heartbeat.
    async fn sync_realtime_labels(&self) {
        let Some(probe) = &self.realtime else { return };
        let labels = probe().labels();
        if self.realtime_labelled.lock().unwrap().as_ref() == Some(&labels) {
            return;
        }
        let url = format!("{}/api/v1/nodes/{}", self.api_url, self.node_name);
        match self
            .client
            .patch(&url)
            .header("content-type", "application/merge-patch+json")
            .json(&json!({ "metadata": { "labels": labels } }))
            .send_retrying(retry::Policy::API)
            .await
        {
            Ok(r) if r.status().is_success() => {
                info!(?labels, "node real-time labels written");
                *self.realtime_labelled.lock().unwrap() = Some(labels);
            }
            Ok(r) => tracing::warn!(status = %r.status(), "node real-time labels not written"),
            Err(e) => tracing::warn!("node real-time labels not written: {e}"),
        }
    }

    /// Build the node status, merging the kubelet-owned conditions into
    /// `existing` (the conditions currently on the object) so third-party
    /// conditions — Cilium's `NetworkUnavailable`, NPD/operator conditions — are
    /// preserved rather than clobbered on every heartbeat (rustkube-node#29).
    fn build_status(&self, existing: &[Value]) -> Value {
        self.status_with(existing, None)
    }

    /// [`Self::build_status`], with Ready False and `not_ready` as its message
    /// when given (a reboot, #239).
    fn status_with(&self, existing: &[Value], not_ready: Option<&str>) -> Value {
        let now = chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();

        // Real system + filesystem stats (no longer faked).
        let (total_mem_ki, cpu_count) = get_system_resources();
        let (fs_total, fs_avail) = ephemeral_fs_stats().unwrap_or((0, 0));
        // Available memory drives MemoryPressure; fall back to "plenty" if unknown.
        // Upstream's eviction signal (#21): memory.available = capacity − the
        // root's working set (cAdvisor's), not MemAvailable; MemAvailable
        // only when the working set cannot be read.
        let avail_mem_ki = crate::node_stats::read_usage()
            .memory_available_bytes
            .map(|b| b / 1024)
            .or_else(available_memory_ki)
            .unwrap_or(total_mem_ki);

        // Eviction-style pressure signals (kubelet defaults: memory.available<100Mi,
        // nodefs.available<10%). PIDPressure only when very few PIDs remain.
        let mem_pressure = avail_mem_ki < 100 * 1024;
        let disk_pressure = fs_total > 0 && (fs_avail as f64 / fs_total as f64) < 0.10;
        let pid_pressure = pid_stats()
            .map(|(used, max)| max.saturating_sub(used) < 2000)
            .unwrap_or(false);

        // ephemeral-storage capacity from the container/pod-storage filesystem;
        // allocatable reserves the 10% eviction headroom.
        let eph_cap_ki = fs_total / 1024;
        let alloc = allocatable(cpu_count, total_mem_ki, eph_cap_ki, &self.reserved);

        let mut status = json!({
            "capacity": {
                "cpu": cpu_count.to_string(),
                "memory": format!("{total_mem_ki}Ki"),
                "pods": self.max_pods.to_string(),
                "ephemeral-storage": format!("{eph_cap_ki}Ki")
            },
            "allocatable": {
                "cpu": alloc.cpu,
                "memory": format!("{}Ki", alloc.memory_ki),
                "pods": self.max_pods.to_string(),
                "ephemeral-storage": format!("{}Ki", alloc.ephemeral_ki)
            },
            "conditions": merge_owned_conditions(
                existing, mem_pressure, disk_pressure, pid_pressure, not_ready, &now,
            ),
            "nodeInfo": {
                "machineID": first_value(&MACHINE_ID_FILES),
                "systemUUID": first_value(&SYSTEM_UUID_FILES),
                "bootID": first_value(&BOOT_ID_FILES),
                "kernelVersion": first_value(&KERNEL_VERSION_FILES),
                "osImage": os_image(),
                "containerRuntimeVersion": &self.runtime_version,
                // The control plane's posture (rustkube#37, #23). No
                // kubeProxyVersion: 1.33 removed it from nodeInfo.
                "kubeletVersion": kubelet_version(),
                "operatingSystem": go_os(),
                "architecture": go_arch()
            },
            "daemonEndpoints": {
                "kubeletEndpoint": { "Port": self.kubelet_port }
            },
            "addresses": build_addresses(&self.node_name)
        });
        // KVM as KubeVirt's device plugin reports it (#65). The status is PUT
        // whole, so a node that loses KVM drops the key on its next pass.
        if self.kvm.as_ref().is_some_and(|probe| probe()) {
            for side in ["capacity", "allocatable"] {
                status[side][KVM_RESOURCE] = json!(KVM_QUANTITY);
            }
        }
        // RDMA verbs, one unit per uverbs device (#348). Likewise dropped on
        // the next pass when the devices go.
        if let Some(units) = self.rdma.as_ref().map(|probe| probe()).filter(|n| *n > 0) {
            for side in ["capacity", "allocatable"] {
                status[side][crate::rdma::RESOURCE] = json!(units.to_string());
            }
        }
        // Isolated cores (#430): the scheduler's resource fit counts them,
        // so a node never has more real-time pods than cores to give.
        if let Some(cores) = self.realtime.as_ref().map(|probe| probe().isolated).filter(|n| *n > 0) {
            for side in ["capacity", "allocatable"] {
                status[side][crate::realtime::RESOURCE] = json!(cores.to_string());
            }
        }
        status
    }
}

/// The condition types the kubelet owns and refreshes each heartbeat. Every
/// other condition on the node (e.g. Cilium's `NetworkUnavailable`, or custom
/// operator/NPD conditions) is left untouched.
const KUBELET_OWNED_CONDITIONS: [&str; 4] =
    ["Ready", "MemoryPressure", "DiskPressure", "PIDPressure"];

/// The Kubernetes version this kubelet reports, matching the control plane's
/// posture (rustkube#37): 1.36 since #23.
pub const KUBERNETES_POSTURE: &str = "v1.36.0";

/// `nodeInfo.kubeletVersion`: the posture, then this build's apimachinery.
pub fn kubelet_version() -> String {
    format!("{KUBERNETES_POSTURE}-rustkube+{}", apimachinery::VERSION)
}

/// What `--system-reserved` / `--kube-reserved` hold back from Pods (#24).
///
/// Upstream's spelling, `cpu=500m,memory=1Gi,ephemeral-storage=1Gi`. Only
/// the resources the kubelet reports are taken: `pid` and anything else is
/// refused at startup rather than read and not applied.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Reserved {
    pub cpu_milli: u64,
    pub memory_bytes: u64,
    pub ephemeral_bytes: u64,
}

impl Reserved {
    /// `""` reserves nothing.
    pub fn parse(spec: &str) -> Result<Reserved, String> {
        let mut r = Reserved::default();
        for item in spec.split(',').map(str::trim).filter(|i| !i.is_empty()) {
            let (k, v) = item
                .split_once('=')
                .ok_or_else(|| format!("{item}: expected <resource>=<quantity>"))?;
            let bad = || format!("{item}: not a quantity");
            match k.trim() {
                "cpu" => r.cpu_milli = parse_cpu_milli(v).ok_or_else(bad)?,
                "memory" => r.memory_bytes = crate::storage::parse_quantity(v).ok_or_else(bad)?,
                "ephemeral-storage" => r.ephemeral_bytes = crate::storage::parse_quantity(v).ok_or_else(bad)?,
                other => {
                    return Err(format!(
                        "{other}: not reserved by this kubelet (cpu, memory, ephemeral-storage); \
                         it enforces no node-allocatable cgroup to hold a pid reservation to"
                    ))
                }
            }
        }
        Ok(r)
    }

    pub fn plus(&self, other: &Reserved) -> Reserved {
        Reserved {
            cpu_milli: self.cpu_milli + other.cpu_milli,
            memory_bytes: self.memory_bytes + other.memory_bytes,
            ephemeral_bytes: self.ephemeral_bytes + other.ephemeral_bytes,
        }
    }
}

/// `500m` → 500, `1.5` → 1500, `2` → 2000.
fn parse_cpu_milli(v: &str) -> Option<u64> {
    let v = v.trim();
    if let Some(m) = v.strip_suffix('m') {
        return m.parse().ok();
    }
    let (whole, frac) = v.split_once('.').unwrap_or((v, ""));
    if frac.len() > 3 || (whole.is_empty() && frac.is_empty()) {
        return None;
    }
    let whole: u64 = if whole.is_empty() { 0 } else { whole.parse().ok()? };
    let frac: u64 = if frac.is_empty() { 0 } else { format!("{frac:0<3}").parse().ok()? };
    Some(whole * 1000 + frac)
}

/// Upstream's default hard eviction for memory (`memory.available<100Mi`),
/// held back from allocatable as upstream does; the kubelet's own
/// MemoryPressure uses the same line.
pub const EVICTION_MEMORY_BYTES: u64 = 100 << 20;

/// Allocatable, upstream's way (#24): capacity − system-reserved −
/// kube-reserved − the hard-eviction threshold (memory 100Mi, nodefs 10%).
pub struct Allocatable {
    pub cpu: String,
    pub memory_ki: u64,
    pub ephemeral_ki: u64,
}

pub fn allocatable(cpus: u64, memory_ki: u64, ephemeral_ki: u64, reserved: &Reserved) -> Allocatable {
    let cpu_milli = (cpus * 1000).saturating_sub(reserved.cpu_milli);
    let cpu = if cpu_milli % 1000 == 0 { (cpu_milli / 1000).to_string() } else { format!("{cpu_milli}m") };
    let memory_ki = memory_ki.saturating_sub((reserved.memory_bytes + EVICTION_MEMORY_BYTES).div_ceil(1024));
    let ephemeral_ki = ephemeral_ki
        .saturating_sub(reserved.ephemeral_bytes.div_ceil(1024))
        .saturating_sub(ephemeral_ki / 10);
    Allocatable { cpu, memory_ki, ephemeral_ki }
}

/// `nodeInfo.kernelVersion`: `uname -r` (#78). The kernel is the node's,
/// whatever domain the kubelet runs in.
const KERNEL_VERSION_FILES: [&str; 1] = ["/proc/sys/kernel/osrelease"];
/// `nodeInfo.bootID`: changes on every boot, as upstream reports it (#78).
const BOOT_ID_FILES: [&str; 1] = ["/proc/sys/kernel/random/boot_id"];
/// `nodeInfo.machineID` (#78): the node's, at /hostroot, before the kubelet's
/// own root (its golden); upstream's two places in each.
const MACHINE_ID_FILES: [&str; 4] = [
    "/hostroot/etc/machine-id",
    "/hostroot/var/lib/dbus/machine-id",
    "/etc/machine-id",
    "/var/lib/dbus/machine-id",
];
/// `nodeInfo.systemUUID`: the firmware's (SMBIOS) UUID, as upstream reads it
/// (#78). Absent on machines without DMI.
const SYSTEM_UUID_FILES: [&str; 1] = ["/sys/class/dmi/id/product_uuid"];

/// The first of `paths` that reads non-empty, trimmed; `""` when none does
/// (what the field said before, and what upstream leaves for an unknown).
fn first_value<P: AsRef<std::path::Path>>(paths: &[P]) -> String {
    paths
        .iter()
        .filter_map(|p| std::fs::read_to_string(p).ok())
        .map(|v| v.trim().to_string())
        .find(|v| !v.is_empty())
        .unwrap_or_default()
}

/// What operating system this node is running, for `nodeInfo.osImage`.
///
/// The release is on the node, in the manifest volume the image carries at
/// `/etc/stormcos/release/version`, and until now nothing surfaced it: a node
/// could not say which release it was running, and neither could anything
/// asking it. Finding out meant querying the registry for which release a
/// boothost synonym pointed at, which is the build's record of what was
/// *published*, not the node's record of what it *booted* — those differ for
/// exactly as long as a node has not rebooted, which is when the question
/// matters most.
///
/// `nodeInfo` is where Kubernetes already answers this, so it is answered
/// there rather than somewhere new: one query for a node tells you the
/// release, the kernel and the kubelet together, and everything that can
/// already read a node object gets it for free.
///
/// Falls back to naming the runtime when the file is absent, which is the
/// honest answer for a kubelet running outside a stormcos image.
fn os_image() -> String {
    // Both paths, because the kubelet runs in a domain of its own.
    //
    // The release volume is mounted on the *node* at /etc/stormcos/release.
    // The kubelet does not see the node's filesystem at its own root -- it
    // gets it at /hostroot, which is why every other node-level file it reads
    // is reached that way. Reading only the first path found nothing and
    // fell back to naming the runtime, which is indistinguishable from a
    // kubelet running outside a stormcos image and was reported as such for
    // a whole release.
    for p in ["/etc/stormcos/release/version", "/hostroot/etc/stormcos/release/version"] {
        if let Ok(v) = std::fs::read_to_string(p) {
            if !v.trim().is_empty() {
                return format!(
                    "StormCOS {} ({} {})",
                    v.trim(),
                    std::env::consts::OS,
                    std::env::consts::ARCH
                );
            }
        }
    }
    format!("rustkube ({} {})", std::env::consts::OS, std::env::consts::ARCH)
}


/// Merge the kubelet-owned conditions into `existing`, keyed by `type`
/// (rustkube-node#29):
/// - foreign conditions (not in `KUBELET_OWNED_CONDITIONS`) are carried
///   through verbatim, so a heartbeat never clobbers them;
/// - each owned condition's `lastTransitionTime` is carried forward from the
///   previous value when its `status` is unchanged, and only stamped `now` on
///   an actual flip — `lastHeartbeatTime` always advances.
fn merge_owned_conditions(
    existing: &[Value],
    mem_pressure: bool,
    disk_pressure: bool,
    pid_pressure: bool,
    not_ready: Option<&str>,
    now: &str,
) -> Value {
    // (type, status, reason, message) for the kubelet-owned conditions.
    let ready = match not_ready {
        Some(why) => ("Ready", "False", "KubeletNotReady", why),
        None => ("Ready", "True", "KubeletReady", "rustkube kubelet is ready"),
    };
    let owned = [
        ready,
        (
            "MemoryPressure",
            if mem_pressure { "True" } else { "False" },
            if mem_pressure { "KubeletHasInsufficientMemory" } else { "KubeletHasSufficientMemory" },
            "",
        ),
        (
            "DiskPressure",
            if disk_pressure { "True" } else { "False" },
            if disk_pressure { "KubeletHasDiskPressure" } else { "KubeletHasNoDiskPressure" },
            "",
        ),
        (
            "PIDPressure",
            if pid_pressure { "True" } else { "False" },
            if pid_pressure { "KubeletHasInsufficientPID" } else { "KubeletHasSufficientPID" },
            "",
        ),
    ];

    // Preserve every condition the kubelet does not own.
    let mut out: Vec<Value> = existing
        .iter()
        .filter(|c| !KUBELET_OWNED_CONDITIONS.contains(&c["type"].as_str().unwrap_or("")))
        .cloned()
        .collect();

    for (typ, status, reason, message) in owned {
        let prev = existing.iter().find(|c| c["type"] == typ);
        // Keep the prior transition time unless the status actually changed.
        let transition = match prev {
            Some(p) if p["status"].as_str() == Some(status) => {
                p["lastTransitionTime"].as_str().unwrap_or(now).to_string()
            }
            _ => now.to_string(),
        };
        let mut cond = json!({
            "type": typ,
            "status": status,
            "reason": reason,
            "lastHeartbeatTime": now,
            "lastTransitionTime": transition,
        });
        if !message.is_empty() {
            cond["message"] = json!(message);
        }
        out.push(cond);
    }
    Value::Array(out)
}

/// Map Rust's `std::env::consts::ARCH` to the Go `GOARCH` string Kubernetes uses.
pub fn go_arch() -> &'static str {
    match std::env::consts::ARCH {
        "x86_64" => "amd64",
        "aarch64" => "arm64",
        "arm" => "arm",
        "powerpc64" => "ppc64le",
        "s390x" => "s390x",
        "riscv64" => "riscv64",
        other => other,
    }
}

/// Map Rust's `std::env::consts::OS` to the Go `GOOS` string Kubernetes uses.
pub fn go_os() -> &'static str {
    match std::env::consts::OS {
        "macos" => "darwin",
        other => other,
    }
}

fn build_addresses(node_name: &str) -> Value {
    let mut addresses = vec![json!({
        "type": "Hostname",
        "address": node_name
    })];
    if let Some(ip) = detect_node_ip() {
        addresses.insert(0, json!({
            "type": "InternalIP",
            "address": ip.to_string()
        }));
    }
    Value::Array(addresses)
}

/// Detect this node's primary IP: the local address a UDP socket would use
/// to reach the outside world. No packet is actually sent.
pub fn detect_node_ip() -> Option<std::net::IpAddr> {
    let socket = std::net::UdpSocket::bind("0.0.0.0:0").ok()?;
    socket.connect("8.8.8.8:53").ok()?;
    let ip = socket.local_addr().ok()?.ip();
    if ip.is_unspecified() {
        None
    } else {
        Some(ip)
    }
}

/// Get system total memory in KiB and CPU count.
fn get_system_resources() -> (u64, u64) {
    let cpu_count = std::thread::available_parallelism()
        .map(|n| n.get() as u64)
        .unwrap_or(1);

    let total_mem_ki = detect_total_memory_ki().unwrap_or(8 * 1024 * 1024); // 8Gi fallback

    (total_mem_ki, cpu_count)
}

/// Total physical memory in KiB.
#[cfg(target_os = "linux")]
fn detect_total_memory_ki() -> Option<u64> {
    let meminfo = std::fs::read_to_string("/proc/meminfo").ok()?;
    for line in meminfo.lines() {
        if let Some(rest) = line.strip_prefix("MemTotal:") {
            return rest.trim().trim_end_matches(" kB").trim().parse().ok();
        }
    }
    None
}

#[cfg(target_os = "macos")]
fn detect_total_memory_ki() -> Option<u64> {
    let out = std::process::Command::new("sysctl")
        .args(["-n", "hw.memsize"])
        .output()
        .ok()?;
    let bytes: u64 = String::from_utf8_lossy(&out.stdout).trim().parse().ok()?;
    Some(bytes / 1024)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn detect_total_memory_ki() -> Option<u64> {
    None
}

/// (total, available) bytes of the filesystem backing container/pod storage —
/// used for `ephemeral-storage` capacity and DiskPressure. Tries the CRI-O /
/// kubelet storage roots, then falls back to `/`.
pub(crate) fn ephemeral_fs_stats() -> Option<(u64, u64)> {
    for p in ["/var/lib/containers", "/var/lib/kubelet", "/var", "/"] {
        if std::path::Path::new(p).exists() {
            if let Some(s) = statvfs_bytes(p) {
                return Some(s);
            }
        }
    }
    None
}

/// Currently-available memory in KiB (MemAvailable), for MemoryPressure.
#[cfg(target_os = "linux")]
fn available_memory_ki() -> Option<u64> {
    let meminfo = std::fs::read_to_string("/proc/meminfo").ok()?;
    for line in meminfo.lines() {
        if let Some(rest) = line.strip_prefix("MemAvailable:") {
            return rest.trim().trim_end_matches(" kB").trim().parse().ok();
        }
    }
    None
}

#[cfg(not(target_os = "linux"))]
fn available_memory_ki() -> Option<u64> {
    None
}

/// (used, max) process IDs, for PIDPressure.
#[cfg(target_os = "linux")]
fn pid_stats() -> Option<(u64, u64)> {
    let max: u64 = std::fs::read_to_string("/proc/sys/kernel/pid_max")
        .ok()?
        .trim()
        .parse()
        .ok()?;
    let used = std::fs::read_dir("/proc")
        .ok()?
        .filter_map(|e| e.ok())
        .filter(|e| {
            e.file_name()
                .to_str()
                .map(|n| !n.is_empty() && n.chars().all(|c| c.is_ascii_digit()))
                .unwrap_or(false)
        })
        .count() as u64;
    Some((used, max))
}

#[cfg(not(target_os = "linux"))]
fn pid_stats() -> Option<(u64, u64)> {
    None
}

/// (total, available) bytes of the filesystem containing `path`, via statvfs(3).
#[cfg(target_os = "linux")]
pub(crate) fn statvfs_bytes(path: &str) -> Option<(u64, u64)> {
    use std::ffi::CString;
    let c = CString::new(path).ok()?;
    // SAFETY: statvfs fills a zeroed buffer; the return code is checked.
    let mut buf: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(c.as_ptr(), &mut buf) } != 0 {
        return None;
    }
    let frsize = buf.f_frsize as u64;
    Some((buf.f_blocks as u64 * frsize, buf.f_bavail as u64 * frsize))
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn statvfs_bytes(_path: &str) -> Option<(u64, u64)> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    /// #24: upstream's flag spelling; pid and unknown resources refused.
    #[test]
    fn reservations_parse_upstreams_spelling() {
        assert_eq!(Reserved::parse("").unwrap(), Reserved::default());
        let r = Reserved::parse("cpu=500m, memory=1Gi,ephemeral-storage=2G").unwrap();
        assert_eq!(r, Reserved { cpu_milli: 500, memory_bytes: 1 << 30, ephemeral_bytes: 2_000_000_000 });
        assert_eq!(Reserved::parse("cpu=1.5").unwrap().cpu_milli, 1500);
        assert_eq!(Reserved::parse("cpu=2").unwrap().cpu_milli, 2000);
        assert!(Reserved::parse("pid=1000").unwrap_err().contains("pid"));
        assert!(Reserved::parse("memory").is_err());
        assert!(Reserved::parse("memory=lots").is_err());
    }

    /// #24: allocatable is capacity less both reservations and the hard
    /// eviction line; a reporter applies it.
    #[test]
    fn allocatable_takes_off_the_reservations_and_eviction() {
        let sys = Reserved::parse("cpu=500m,memory=1Gi").unwrap();
        let kube = Reserved::parse("cpu=500m,memory=512Mi,ephemeral-storage=1Gi").unwrap();
        let a = allocatable(4, 8 << 20, 100 << 20, &sys.plus(&kube));
        assert_eq!(a.cpu, "3");
        assert_eq!(a.memory_ki, (8 << 20) - (1 << 20) - (512 << 10) - (100 << 10));
        assert_eq!(a.ephemeral_ki, (100 << 20) - (1 << 20) - (10 << 20));
        assert_eq!(allocatable(4, 1 << 20, 0, &Reserved::parse("cpu=250m").unwrap()).cpu, "3750m");
        // Nothing reserved: only the eviction line.
        let none = allocatable(2, 4 << 20, 0, &Reserved::default());
        assert_eq!((none.cpu.as_str(), none.memory_ki), ("2", (4 << 20) - (100 << 10)));

        let st = NodeReporter::new("http://x", "n1").with_reserved(Reserved::parse("cpu=1").unwrap()).build_status(&[]);
        let cap: u64 = st["capacity"]["cpu"].as_str().unwrap().parse().unwrap();
        assert_eq!(st["allocatable"]["cpu"], json!((cap - 1).to_string()));
    }

    /// #23: the 1.36 posture; no kubeProxyVersion (removed in 1.33).
    #[test]
    fn node_info_reports_the_1_36_posture() {
        let st = NodeReporter::new("http://x", "n1").build_status(&[]);
        let info = &st["nodeInfo"];
        assert!(info["kubeletVersion"].as_str().unwrap().starts_with("v1.36.0-rustkube+"), "{info}");
        assert!(info.get("kubeProxyVersion").is_none(), "{info}");
    }

    /// #78: the first readable non-empty file wins, trimmed; none is "".
    #[test]
    fn node_info_values_come_from_the_first_file_that_has_one() {
        let dir = tempfile::tempdir().unwrap();
        let (a, b, c) = (dir.path().join("a"), dir.path().join("b"), dir.path().join("c"));
        std::fs::write(&b, " \n").unwrap();
        std::fs::write(&c, "6.12.7-stormcos\n").unwrap();
        assert_eq!(first_value(&[&a, &b, &c]), "6.12.7-stormcos");
        assert_eq!(first_value(&[&a, &b]), "");
    }

    /// #78: kernelVersion and bootID are this machine's (Linux, where tests
    /// run); a status no longer carries them empty.
    #[test]
    fn the_node_reports_its_kernel_and_boot() {
        let st = NodeReporter::new("http://x", "n1").build_status(&[]);
        let info = &st["nodeInfo"];
        let kernel = std::fs::read_to_string("/proc/sys/kernel/osrelease").unwrap();
        assert_eq!(info["kernelVersion"], kernel.trim());
        assert!(!info["kernelVersion"].as_str().unwrap().is_empty());
        assert_eq!(info["bootID"].as_str().unwrap().len(), 36, "{info}");
        assert!(info["machineID"].is_string() && info["systemUUID"].is_string());
    }

    /// #348: RDMA verbs as `rdma.storm.io/hca`, one unit per uverbs device;
    /// none (or no probe: a runtime that cannot bind them) says nothing.
    #[test]
    fn a_node_with_rdma_verbs_advertises_them() {
        let units = |n: u32| -> RdmaProbe { std::sync::Arc::new(move || n) };
        let st = NodeReporter::new("http://x", "n1").with_rdma(units(2)).build_status(&[]);
        assert_eq!(st["capacity"][crate::rdma::RESOURCE], "2");
        assert_eq!(st["allocatable"][crate::rdma::RESOURCE], "2");
        let none = NodeReporter::new("http://x", "n1").with_rdma(units(0)).build_status(&[]);
        assert!(none["capacity"].get(crate::rdma::RESOURCE).is_none());
        let no_probe = NodeReporter::new("http://x", "n1").build_status(&[]);
        assert!(no_probe["allocatable"].get(crate::rdma::RESOURCE).is_none());
    }

    /// #430: the isolated set as `stormpump.io/isolated-cores` (whole cores),
    /// and the labels saying what the node can give; none isolated reports
    /// no resource and `stormpump.io/realtime=none`.
    #[test]
    fn a_node_with_isolated_cores_advertises_them_and_labels_its_kernel() {
        use crate::realtime::{NodeFacts, Preempt, LABEL_PREEMPT, LABEL_REALTIME, RESOURCE};
        let facts = |isolated: u16, preempt: Preempt| -> RealtimeProbe {
            std::sync::Arc::new(move || NodeFacts { isolated, preempt })
        };
        let r = NodeReporter::new("http://x", "n1").with_realtime(facts(4, Preempt::Dynamic));
        let st = r.build_status(&[]);
        assert_eq!((st["capacity"][RESOURCE].as_str(), st["allocatable"][RESOURCE].as_str()), (Some("4"), Some("4")));
        let meta = r.node_metadata();
        assert_eq!((meta["labels"][LABEL_REALTIME].as_str(), meta["labels"][LABEL_PREEMPT].as_str()), (Some("soft"), Some("dynamic")));
        let hard = NodeReporter::new("http://x", "n1").with_realtime(facts(2, Preempt::Rt));
        assert_eq!(hard.node_metadata()["labels"][LABEL_REALTIME], "hard");
        let none = NodeReporter::new("http://x", "n1").with_realtime(facts(0, Preempt::Dynamic));
        assert!(none.build_status(&[])["allocatable"].get(RESOURCE).is_none());
        assert_eq!(none.node_metadata()["labels"][LABEL_REALTIME], "none");
        let no_probe = NodeReporter::new("http://x", "n1");
        assert!(no_probe.node_metadata()["labels"].get(LABEL_REALTIME).is_none());
    }

    /// #165: capacity and allocatable `pods` are `--max-pods`, 110 unless set.
    #[test]
    fn the_node_reports_its_configured_pod_capacity() {
        let pods = |r: &NodeReporter| {
            let st = r.build_status(&[]);
            (st["capacity"]["pods"].clone(), st["allocatable"]["pods"].clone())
        };
        let r = NodeReporter::new("http://x", "n1");
        assert_eq!(pods(&r), (json!("110"), json!("110")));
        let r = r.with_max_pods(250);
        assert_eq!(pods(&r), (json!("250"), json!("250")));
    }

    /// #65: a VM-capable node says so through the API; a node without KVM, or
    /// one that runs no VMs, does not.
    #[test]
    fn a_node_with_kvm_advertises_it() {
        let kvm = |on: bool| -> KvmProbe { std::sync::Arc::new(move || on) };
        let with = NodeReporter::new("http://x", "n1").with_kvm(kvm(true));
        let st = with.build_status(&[]);
        assert_eq!(st["capacity"][KVM_RESOURCE], "1k");
        assert_eq!(st["allocatable"][KVM_RESOURCE], "1k");
        let meta = with.node_metadata();
        assert_eq!(meta["labels"][KVM_LABEL], "true");
        assert_eq!(meta["labels"][SCHEDULABLE_LABEL], "true");

        let without = NodeReporter::new("http://x", "n1").with_kvm(kvm(false));
        assert!(without.build_status(&[])["allocatable"].get(KVM_RESOURCE).is_none());
        let meta = without.node_metadata();
        assert!(meta["labels"].get(KVM_LABEL).is_none());
        assert_eq!(meta["labels"][SCHEDULABLE_LABEL], "false");

        let no_vms = NodeReporter::new("http://x", "n1");
        assert!(no_vms.build_status(&[])["allocatable"].get(KVM_RESOURCE).is_none());
        assert!(no_vms.node_metadata()["labels"].get(SCHEDULABLE_LABEL).is_none());

        assert_eq!(
            kvm_labels_patch(false),
            json!({ "metadata": { "labels": { KVM_LABEL: null, SCHEDULABLE_LABEL: "false" } } }),
            "losing KVM removes our label and says unschedulable"
        );
    }

    /// The labels are patched on an existing node at the first heartbeat and
    /// again only when KVM comes or goes.
    #[tokio::test]
    async fn kvm_labels_are_patched_only_when_they_change() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let patches = std::sync::Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
        let seen = patches.clone();
        let app = axum::Router::new().route(
            "/api/v1/nodes/n1",
            axum::routing::patch(move |axum::Json(body): axum::Json<Value>| {
                let seen = seen.clone();
                async move {
                    seen.lock().unwrap().push(body);
                    axum::Json(json!({}))
                }
            }),
        );
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", l.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(l, app).await.unwrap() });

        let on = std::sync::Arc::new(AtomicBool::new(true));
        let probe = on.clone();
        let r = NodeReporter::new(&url, "n1")
            .with_kvm(std::sync::Arc::new(move || probe.load(Ordering::SeqCst)));
        r.sync_kvm_labels().await;
        r.sync_kvm_labels().await;
        on.store(false, Ordering::SeqCst);
        r.sync_kvm_labels().await;
        let got = patches.lock().unwrap().clone();
        assert_eq!(got, vec![kvm_labels_patch(true), kvm_labels_patch(false)]);
    }

    fn types(v: &Value) -> Vec<String> {
        v.as_array()
            .unwrap()
            .iter()
            .map(|c| c["type"].as_str().unwrap().to_string())
            .collect()
    }
    fn cond<'a>(v: &'a Value, t: &str) -> &'a Value {
        v.as_array().unwrap().iter().find(|c| c["type"] == t).unwrap()
    }

    #[test]
    fn preserves_foreign_conditions() {
        // The Cilium case: NetworkUnavailable must survive a heartbeat.
        let existing = json!([
            {"type": "NetworkUnavailable", "status": "False", "reason": "CiliumIsUp",
             "lastHeartbeatTime": "t0", "lastTransitionTime": "t0"}
        ]);
        let merged = merge_owned_conditions(existing.as_array().unwrap(), false, false, false, None, "t1");
        let ts = types(&merged);
        assert!(ts.contains(&"NetworkUnavailable".to_string()));
        for owned in ["Ready", "MemoryPressure", "DiskPressure", "PIDPressure"] {
            assert!(ts.contains(&owned.to_string()), "missing {owned}");
        }
        // Foreign condition carried through untouched.
        assert_eq!(cond(&merged, "NetworkUnavailable")["reason"], "CiliumIsUp");
        assert_eq!(cond(&merged, "NetworkUnavailable")["lastTransitionTime"], "t0");
        assert_eq!(cond(&merged, "Ready")["status"], "True");
    }

    #[test]
    fn carries_transition_time_when_status_unchanged() {
        // Ready was already True at t0; a heartbeat at t1 keeps the transition
        // time but advances the heartbeat time.
        let existing = json!([
            {"type": "Ready", "status": "True", "lastHeartbeatTime": "t0", "lastTransitionTime": "t0"}
        ]);
        let merged = merge_owned_conditions(existing.as_array().unwrap(), false, false, false, None, "t1");
        let ready = cond(&merged, "Ready");
        assert_eq!(ready["lastTransitionTime"], "t0", "transition time must not churn");
        assert_eq!(ready["lastHeartbeatTime"], "t1", "heartbeat time must advance");
    }

    #[test]
    fn stamps_transition_time_on_flip() {
        // DiskPressure flips False -> True: transition time updates to now.
        let existing = json!([
            {"type": "DiskPressure", "status": "False", "lastHeartbeatTime": "t0", "lastTransitionTime": "t0"}
        ]);
        let merged = merge_owned_conditions(existing.as_array().unwrap(), false, true, false, None, "t1");
        let dp = cond(&merged, "DiskPressure");
        assert_eq!(dp["status"], "True");
        assert_eq!(dp["lastTransitionTime"], "t1", "flip must stamp now");
    }

    /// #239: a reboot's write says NotReady (a fresh transition), the next
    /// one Ready again (another), so the condition shows the reboot.
    #[test]
    fn a_reboot_flips_ready_through_not_ready() {
        let before = json!([
            {"type": "Ready", "status": "True", "reason": "KubeletReady", "lastHeartbeatTime": "t0", "lastTransitionTime": "t0"}
        ]);
        let down = merge_owned_conditions(before.as_array().unwrap(), false, false, false, Some("node rebooted"), "t1");
        let r = cond(&down, "Ready");
        assert_eq!((r["status"].as_str(), r["reason"].as_str()), (Some("False"), Some("KubeletNotReady")));
        assert_eq!(r["message"], "node rebooted");
        assert_eq!(r["lastTransitionTime"], "t1");
        let up = merge_owned_conditions(down.as_array().unwrap(), false, false, false, None, "t2");
        let r = cond(&up, "Ready");
        assert_eq!((r["status"].as_str(), r["lastTransitionTime"].as_str()), (Some("True"), Some("t2")));
    }

    #[test]
    fn fresh_node_gets_all_owned_conditions() {
        let merged = merge_owned_conditions(&[], false, false, false, None, "t1");
        assert_eq!(types(&merged).len(), 4);
        assert_eq!(cond(&merged, "Ready")["lastTransitionTime"], "t1");
    }

    #[test]
    fn labels_parse_and_a_typo_is_skipped_not_invented() {
        assert_eq!(
            parse_key_values("a=1,b=2"),
            vec![("a".into(), "1".into()), ("b".into(), "2".into())]
        );
        // No `=`: skipped, rather than becoming a label with an empty value.
        assert_eq!(parse_key_values("oops"), Vec::<(String, String)>::new());
        assert_eq!(parse_key_values(""), Vec::<(String, String)>::new());
        // An intentionally empty value is kept.
        assert_eq!(parse_key_values("k="), vec![("k".into(), String::new())]);
    }

    #[test]
    fn taints_parse_with_and_without_a_value() {
        let t = parse_taints("node.cilium.io/agent-not-ready:NoSchedule");
        assert_eq!(t.len(), 1);
        assert_eq!(t[0]["key"], "node.cilium.io/agent-not-ready");
        assert_eq!(t[0]["effect"], "NoSchedule");
        assert!(t[0].get("value").is_none(), "no value must mean no value key");

        let t = parse_taints("dedicated=gpu:NoExecute,other:PreferNoSchedule");
        assert_eq!(t.len(), 2);
        assert_eq!(t[0]["value"], "gpu");
        assert_eq!(t[1]["effect"], "PreferNoSchedule");
    }

    /// A malformed taint is dropped, never defaulted. Registering tainted
    /// exists to keep workloads off; a wrong effect fails toward running
    /// things that should not run.
    #[test]
    fn a_malformed_taint_is_dropped_not_defaulted() {
        assert!(parse_taints("noeffect").is_empty());
        assert!(parse_taints("key:Nonsense").is_empty());
        assert!(parse_taints(":NoSchedule").is_empty());
        // The good one in a list still survives.
        assert_eq!(parse_taints("bad,good:NoSchedule").len(), 1);
    }

    #[test]
    fn registration_metadata_carries_labels_annotations_and_taints() {
        let r = NodeReporter::new("http://x", "n1").with_registration(
            vec![("tier".into(), "edge".into())],
            vec![("storm.io/rack".into(), "r7".into())],
            parse_taints("node.cilium.io/agent-not-ready:NoSchedule"),
        );
        let meta = r.node_metadata();
        assert_eq!(meta["labels"]["tier"], "edge");
        // The built-ins are still there.
        assert_eq!(meta["labels"]["kubernetes.io/hostname"], "n1");
        assert_eq!(meta["annotations"]["storm.io/rack"], "r7");
        let spec = r.node_spec();
        assert_eq!(spec["taints"][0]["key"], "node.cilium.io/agent-not-ready");
    }

    /// No registration options means no empty annotations map and no taints
    /// key — an empty `taints: []` on a Node is not the same as absent to
    /// every controller that reads it.
    #[test]
    fn no_options_means_no_keys() {
        let r = NodeReporter::new("http://x", "n1");
        assert!(r.node_metadata().get("annotations").is_none());
        assert!(r.node_spec().get("taints").is_none());
    }
}
