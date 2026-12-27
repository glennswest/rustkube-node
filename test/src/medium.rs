//! `medium` (< 30 min): claims of the built-in `stormblock` class, end to
//! end through the API (#64).
//!
//! **Sizes.** One claim at every class of the ladder the kubelet offers
//! (`pkg/kubelet/src/storage.rs` `SIZE_CLASSES`), and arbitrary sizes: the
//! smallest request (1 byte), just over a class (1Mi+1, 17Mi), decimal and
//! fractional units (1500M, 3.5Gi), and 600Gi. Each, [`SIZE_CASES_AT_ONCE`] at a time, the largest first:
//!
//! 1. a claim and a pod that mounts it, writes 64 KiB, reads it back, and
//!    checks that the filesystem's size is in (the class below, the class the
//!    request rounds to];
//! 2. the claim is Bound and its status capacity is that class;
//! 3. pod and claim deleted, and the PV is gone (reclaimed: the clone deleted
//!    on the node).
//!
//! **Raw block** (`volumeMode: Block`, #67): claims of 1Mi, 20Ti (the 64Ti
//! class) and 1Pi, each a device at `volumeDevices[].devicePath`; the pod
//! writes and reads back at offset 0 and the device is exactly its class.
//! Every class is an ext4 blank too, up to 1Pi (#149): a 20Ti *filesystem*
//! claim is a size case of the 64Ti class like any other. One more 1Mi claim
//! has its device outside `/dev`, which tells the kubelet's half of a raw
//! block claim from what the engine does to `/dev` afterwards.
//!
//! **Above the ladder** (2Pi): refused, not stuck. The pod is placed with
//! `spec.nodeName`, since a scheduler reading the node's capacity would refuse
//! it first and the kubelet's own check would never be reached. It waits with
//! the reason ("larger than the largest size class") on its status or in an
//! Event, and the claim is never Bound.
//!
//! **Minting.** A class with no blank on the node is minted on first use,
//! which for 1 TiB is minutes of formatting (stormblock#141). Every case has
//! [`Env::mint_budget`] to finish; the `ms` of the 1Ti case is that time.
//!
//! **Larger than the node.** A case whose class is above the node's published
//! `maximumVolumeSize` (read once, before the size cases) is checked as a
//! refusal instead: the pod waits with "not enough room" and the claim is
//! never Bound. Waiting the whole mint budget for room that cannot appear
//! held a slot for 20 minutes per such case, and the 1Ti mint, behind the
//! larger ones, began 20 minutes into the run (#209).
//!
//! **No room at all** (`pvc-room`, #495). Such a refusal says something only
//! about a class that is too large for a node that takes smaller ones. A node
//! whose published maximum is below the smallest class can give nobody a
//! claim: `pvc-room` fails with that maximum and the kubelet's own reason (a
//! 1Mi claim's, for a pod past the scheduler), and the size cases and
//! `pvc-overcommit-refused` are skips, never passes.
//!
//! **Overcommit refused** (#62): the test node's published CSIStorageCapacity
//! (`kube-system/stormblock-<node>`) says the largest class that still fits;
//! a claim one class above it, for a pod pinned to that node, must wait with
//! the reason ("not enough room", or the scheduler's "no published storage
//! capacity") and never bind. Skip when the node can still take the largest
//! class.
//!
//! **Golden versions** (#86): the four cases of [`crate::versions`], last
//! before the reclaim check. A version the node lacks is fetched from forge.

use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::api::{self, s, Api};
use crate::env::Env;
use crate::k8s::{self, MIB};
use crate::report::{Outcome, Report};

const MARGIN: Duration = Duration::from_secs(180);
const BYTES: u64 = 64 * 1024;

/// The kubelet's ladder, in bytes. The same list as `SIZE_CLASSES`; a class
/// added there and not here is a claim this suite rounds wrongly, and the
/// size check says so.
pub const LADDER: &[(&str, u64)] = &[
    ("1Mi", MIB),
    ("16Mi", 16 * MIB),
    ("64Mi", 64 * MIB),
    ("256Mi", 256 * MIB),
    ("1Gi", 1024 * MIB),
    ("4Gi", 4 * 1024 * MIB),
    ("16Gi", 16 * 1024 * MIB),
    ("64Gi", 64 * 1024 * MIB),
    ("256Gi", 256 * 1024 * MIB),
    ("1Ti", 1024 * 1024 * MIB),
    ("4Ti", 4 * 1024 * 1024 * MIB),
    ("16Ti", 16 * 1024 * 1024 * MIB),
    // ext4 since #149 (stormblock#289). Above a test node's room they are
    // refusal checks (#209), not mints.
    ("64Ti", 64 * 1024 * 1024 * MIB),
    ("256Ti", 256 * 1024 * 1024 * MIB),
    ("1Pi", 1024 * 1024 * 1024 * MIB),
];

/// Raw block claims: a test name and the request.
pub const BLOCK_CASES: &[(&str, &str)] = &[("1mi", "1Mi"), ("20ti", "20Ti"), ("1pi", "1Pi")];

/// One claim: a test name and the request, verbatim, and whether it is a raw
/// block claim.
pub struct Case {
    pub name: String,
    pub request: String,
    pub block: bool,
    /// A block claim's `devicePath`, when not [`k8s::DEV_PATH`].
    pub device_at: Option<&'static str>,
}

/// Every class, then the arbitrary sizes. 2Ti is separate (`above-ladder`).
pub fn cases() -> Vec<Case> {
    let mut v: Vec<Case> = LADDER
        .iter()
        .map(|(q, _)| Case { name: format!("class-{}", q.to_ascii_lowercase()), request: q.to_string(), block: false, device_at: None })
        .collect();
    for (name, request) in [
        ("smallest", "1"),
        ("1mi-plus-1", "1048577"),
        ("17mi", "17Mi"),
        ("1500m", "1500M"),
        ("3.5gi", "3.5Gi"),
        ("600gi", "600Gi"),
        ("20ti", "20Ti"),
    ] {
        v.push(Case { name: name.into(), request: request.into(), block: false, device_at: None });
    }
    for (name, request) in BLOCK_CASES {
        v.push(Case { name: format!("block-{name}"), request: request.to_string(), block: true, device_at: None });
    }
    v.push(Case { name: "block-1mi-outside-dev".into(), request: "1Mi".into(), block: true, device_at: Some("/block/xvda") });
    v
}

/// The class a request rounds to, and the class below it (0 for the first):
/// the filesystem must be larger than `lo` and at most `hi`. `None` above
/// the ladder. A block claim rounds as a filesystem one does (#149).
pub fn class_range(request: &str, block: bool) -> Option<(u64, u64)> {
    let _ = block;
    let want = api::quantity_bytes(request)?;
    let i = LADDER.iter().position(|(_, b)| *b >= want)?;
    Some((if i == 0 { 0 } else { LADDER[i - 1].1 }, LADDER[i].1))
}

/// The pod cases (`pods.rs`), started by the caller alongside these: run in
/// parallel with the storage cases, and awaited before the final drain,
/// which deletes every pod of the run.
pub type PodCases = tokio::task::JoinHandle<Vec<(String, Outcome, u128)>>;

/// Record the pod cases' results.
pub async fn record_pod_cases(cases: PodCases, r: &mut Report) {
    match cases.await {
        Ok(v) => {
            for (name, o, ms) in v {
                r.record(&name, o, ms, None);
            }
        }
        Err(e) => {
            r.record("pod-cases", Outcome::Infra(format!("panicked: {e}")), 0, None);
        }
    }
}

/// Size cases running at once (#64). All twenty at once (every class blank a
/// format, claims up to 16Ti and 1Pi) took the node's apiserver down twice
/// (fff1f4d9d9 on the Dell, 63a3c5201b on server3): this suite checks
/// behaviour, it is not a stress test. The `ms` of a case counts from when it
/// started, not from when it was queued.
pub const SIZE_CASES_AT_ONCE: usize = 3;

pub async fn run(env: Arc<Env>, api: Api, r: &mut Report, pod_cases: PodCases) {
    // A few at a time, the largest first: a 1 TiB mint may take much of the
    // 30 minutes, and it should not wait behind the small classes.
    let gate = Arc::new(tokio::sync::Semaphore::new(SIZE_CASES_AT_ONCE));
    let max = Arc::new(node_max(&env, &api).await);
    let full = no_room(&max);
    let t = Instant::now();
    let o = match (&full, max.as_ref()) {
        (Some(why), _) => room_refused(&env, &api, why).await,
        (None, Ok((q, _))) => Outcome::Pass(format!("the node publishes maximumVolumeSize {q}")),
        (None, Err(e)) => Outcome::Skip(format!("not known, so every size is tried: {e}")),
    };
    r.record("pvc-room", o, t.elapsed().as_millis(), None);
    let mut ordered: Vec<(usize, Case)> = cases().into_iter().enumerate().collect();
    if let Some(why) = &full {
        for (_, c) in ordered.drain(..) {
            r.record(&format!("pvc-size-{}", c.name), Outcome::Skip(format!("no claim made: {why} (pvc-room)")), 0, None);
        }
    }
    ordered.sort_by_key(|(_, c)| std::cmp::Reverse(api::quantity_bytes(&c.request).unwrap_or(0)));
    let mut tasks = Vec::new();
    for (i, c) in ordered {
        let (env, api, gate, max) = (env.clone(), api.clone(), gate.clone(), max.clone());
        tasks.push(tokio::spawn(async move {
            let _turn = gate.acquire_owned().await;
            let t = Instant::now();
            let o = match too_large(&c, &max) {
                Some(why) => match refused(&env, &api, &format!("sz-{}", c.name.replace('.', "-")), &c.request, &ROOM, c.block, Pin::Selector).await {
                    Outcome::Pass(d) => Outcome::Pass(format!("{why}: {d}")),
                    other => other,
                },
                None => size_case(&env, &api, &c, i as u64 + 1).await,
            };
            (format!("pvc-size-{}", c.name), o, t.elapsed().as_millis())
        }));
    }
    let above = {
        let (env, api) = (env.clone(), api.clone());
        tokio::spawn(async move {
            let t = Instant::now();
            let o = above_ladder(&env, &api).await;
            ("pvc-size-above-ladder".to_string(), o, t.elapsed().as_millis())
        })
    };
    tasks.push(above);
    for t in tasks {
        match t.await {
            Ok((name, o, ms)) => {
                r.record(&name, o, ms, None);
            }
            Err(e) => {
                r.record("pvc-size", Outcome::Fail(format!("a case panicked: {e}")), 0, None);
            }
        }
    }
    let t = Instant::now();
    let o = match &full {
        Some(why) => Outcome::Skip(format!("a refusal would prove nothing: {why} (pvc-room)")),
        None => overcommit_refused(&env, &api).await,
    };
    r.record("pvc-overcommit-refused", o, t.elapsed().as_millis(), None);
    // The node's own volumes (#59): complete pairs, and a deleted claim back.
    let t = Instant::now();
    let o = crate::node_volumes::pairs(&env, &api).await;
    r.record("node-volumes-pairs", o, t.elapsed().as_millis(), None);
    let t = Instant::now();
    let o = crate::node_volumes::mirrors(&env, &api).await;
    r.record("node-services-namespaces", o, t.elapsed().as_millis(), None);
    let t = Instant::now();
    let o = crate::node_volumes::restored(&env, &api, within(&env, Duration::from_secs(120))).await;
    r.record("node-volumes-restored", o, t.elapsed().as_millis(), None);
    record_pod_cases(pod_cases, r).await;
    // A tag selects a golden version (#86): forward, back, forward again.
    crate::versions::cases(&env, &api, r).await;

    let t = Instant::now();
    let o = match k8s::drain(&env, &api, env.budget(Duration::from_secs(300), Duration::from_secs(10))).await {
        Ok(left) if left.is_empty() => Outcome::Pass("nothing of this run is left: pods, claims and their PVs are gone".into()),
        Ok(left) => Outcome::Fail(format!("PVs not reclaimed: {}", left.join(", "))),
        Err(e) => Outcome::Infra(e),
    };
    r.record("reclaim-all", o, t.elapsed().as_millis(), None);
}

fn within(env: &Env, want: Duration) -> Duration {
    env.budget(want, MARGIN)
}

/// What a refusal for room says: the kubelet's words, or the scheduler's.
const ROOM: [&str; 2] = ["not enough room", "no published storage capacity"];

/// The node's published `maximumVolumeSize` (#62), or why it is not known.
async fn node_max(env: &Env, api: &Api) -> Result<(String, u64), String> {
    let path = format!("/apis/storage.k8s.io/v1/namespaces/kube-system/csistoragecapacities/stormblock-{}", env.node_name);
    let cap = api.get(&path).await?.ok_or_else(|| format!("node {} publishes no CSIStorageCapacity ({path})", env.node_name))?;
    let q = s(&cap, "/maximumVolumeSize").to_string();
    let b = api::quantity_bytes(&q).ok_or_else(|| format!("maximumVolumeSize {q:?} is not a quantity"))?;
    Ok((q, b))
}

/// Why no claim at all fits on the test node: its published maximum is below
/// the smallest class (#495). `None` when one fits, or when it is not known.
pub fn no_room(max: &Result<(String, u64), String>) -> Option<String> {
    let (q, max) = max.as_ref().ok()?;
    let (smallest, bytes) = LADDER[0];
    (*max < bytes).then(|| format!("the node's maximumVolumeSize is {q}, below the smallest class {smallest}"))
}

/// `pvc-room` on a node with no room: always a failure, with the kubelet's own
/// reason, which names what fills the node.
async fn room_refused(env: &Env, api: &Api, why: &str) -> Outcome {
    match refused(env, api, "sz-room", LADDER[0].0, &ROOM[..1], false, Pin::Node).await {
        Outcome::Pass(said) => Outcome::Fail(format!("{why}, so nobody can have a claim here: {said}")),
        Outcome::Fail(e) => Outcome::Fail(format!("{why}, and its kubelet did not refuse a claim for room: {e}")),
        other => other,
    }
}

/// Why `c` cannot fit on the test node (its class is above the published
/// maximum), or `None` when it can, or when the maximum is not known: then
/// the case runs as a size case, as before #209.
pub fn too_large(c: &Case, max: &Result<(String, u64), String>) -> Option<String> {
    let (q, max) = max.as_ref().ok()?;
    let (_, hi) = class_range(&c.request, c.block)?;
    (hi > *max).then(|| format!("class {} is above the node's maximumVolumeSize {q}, so refused", k8s_q(hi)))
}

/// A class's bytes as the ladder writes it (`1Ti`).
fn k8s_q(b: u64) -> String {
    LADDER.iter().find(|(_, x)| *x == b).map(|(q, _)| q.to_string()).unwrap_or_else(|| b.to_string())
}

/// Claim `request`, mount, write, check the size, delete, check reclaimed.
async fn size_case(env: &Env, api: &Api, c: &Case, seed: u64) -> Outcome {
    let Some((lo, hi)) = class_range(&c.request, c.block) else {
        return Outcome::Infra(format!("{} does not round to a class here", c.request));
    };
    let name = format!("sz-{}", c.name.replace('.', "-"));
    let claim = if c.block { k8s::block_claim(env, &name, &c.request) } else { k8s::claim(env, &name, &c.request) };
    if let Err(e) = api.create(&k8s::pvcs(env), &claim).await {
        return Outcome::Infra(e);
    }
    // A raw device is exactly its class: (hi - 1, hi].
    let lo = if c.block { hi - 1 } else { lo };
    let args = [seed.to_string(), BYTES.to_string(), lo.to_string(), hi.to_string()];
    let pod = if c.block {
        k8s::work_device_at(env, &name, &name, c.device_at.unwrap_or(k8s::DEV_PATH), "sized", &args)
    } else {
        k8s::work(env, &name, &name, "sized", &args)
    };
    if let Err(e) = api.create(&k8s::pods(env), &pod).await {
        return Outcome::Infra(e);
    }
    let done = match k8s::pod_done(env, api, &name, within(env, env.mint_budget)).await {
        Ok(d) => d,
        Err(e) => return Outcome::Fail(e),
    };
    // The workload's own line: the status has no termination message (#162).
    let said = if done.message.is_empty() {
        k8s::log(env, api, &name, false).await.unwrap_or_else(|e| format!("(no log: {e})"))
    } else {
        done.message.clone()
    };
    let said = said.trim();
    if done.phase != "Succeeded" {
        return Outcome::Fail(format!("request {}: pod failed on {}: {said}", c.request, done.node));
    }
    let class = LADDER.iter().find(|(_, b)| *b == hi).map(|(q, _)| *q).unwrap_or("?");

    // Bound, and saying the class it rounded to.
    let claim_path = format!("{}/{name}", k8s::pvcs(env));
    let pvc = match api.get(&claim_path).await {
        Ok(Some(p)) => p,
        Ok(None) => return Outcome::Fail(format!("claim {name} is gone")),
        Err(e) => return Outcome::Infra(e),
    };
    let (phase, pv) = (s(&pvc, "/status/phase").to_string(), s(&pvc, "/spec/volumeName").to_string());
    let status = s(&pvc, "/status/capacity/storage").to_string();
    let mut wrong = Vec::new();
    if phase != "Bound" {
        wrong.push(format!("claim is {phase:?}, not Bound"));
    }
    if api::quantity_bytes(&status) != Some(hi) {
        wrong.push(format!("claim status capacity is {status:?}, not {class}"));
    }

    // Deleted, and reclaimed.
    let t = Instant::now();
    let pod_path = format!("{}/{name}", k8s::pods(env));
    if let Err(e) = api.delete(&pod_path).await {
        return Outcome::Infra(e);
    }
    if let Err(e) = k8s::gone(api, &pod_path, within(env, Duration::from_secs(120))).await {
        wrong.push(e);
    } else if let Err(e) = api.delete(&claim_path).await {
        return Outcome::Infra(e);
    } else if pv.is_empty() {
        wrong.push("the claim named no PV".into());
    } else if let Err(e) = k8s::gone(api, &format!("{}/{pv}", k8s::PVS), within(env, Duration::from_secs(300))).await {
        wrong.push(format!("not reclaimed: {e}"));
    }
    let detail = format!(
        "request {} -> {class} on {}: {}; claim status {status:?}; deleted and reclaimed in {} s",
        c.request,
        done.node,
        said,
        t.elapsed().as_secs()
    );
    if wrong.is_empty() {
        Outcome::Pass(detail)
    } else {
        Outcome::Fail(format!("{}; {detail}", wrong.join("; ")))
    }
}

/// 2Pi: the pod waits with the reason, and the claim is never Bound.
async fn above_ladder(env: &Env, api: &Api) -> Outcome {
    refused(env, api, "sz-above-ladder", "2Pi", &["larger than the largest size class"], false, Pin::Node).await
}

/// One class above what the test node says it can still take (#62).
async fn overcommit_refused(env: &Env, api: &Api) -> Outcome {
    let path = format!("/apis/storage.k8s.io/v1/namespaces/kube-system/csistoragecapacities/stormblock-{}", env.node_name);
    let cap = match api.get(&path).await {
        Ok(Some(c)) => c,
        Ok(None) => return Outcome::Fail(format!("node {} publishes no CSIStorageCapacity ({path})", env.node_name)),
        Err(e) => return Outcome::Infra(e),
    };
    let q = s(&cap, "/maximumVolumeSize").to_string();
    let Some(max) = api::quantity_bytes(&q) else {
        return Outcome::Fail(format!("maximumVolumeSize {q:?} is not a quantity"));
    };
    // The room can go during the run: a refusal is then no proof either (#495).
    if let Some(why) = no_room(&Ok((q, max))) {
        return Outcome::Fail(format!("{why}, though it had room when the run began"));
    }
    let all: Vec<(&str, u64)> = LADDER.to_vec();
    let Some((request, _)) = all.iter().find(|(_, b)| *b > max) else {
        return Outcome::Skip(format!("node {} can still take the largest class (maximumVolumeSize {max})", env.node_name));
    };
    // Block, so a class past the ext4 ones is refused for room, not for
    // having no filesystem.
    match refused(env, api, "sz-overcommit", request, &ROOM, true, Pin::Selector).await {
        Outcome::Pass(d) => Outcome::Pass(format!("{request} with maximumVolumeSize {}: {d}", s(&cap, "/maximumVolumeSize"))),
        other => other,
    }
}

/// How a refused case's pod reaches the test node.
#[derive(Clone, Copy)]
enum Pin {
    /// Through the scheduler, kept to the node (a scheduler that does not read
    /// capacity cannot place it elsewhere): the scheduler's refusal counts.
    Selector,
    /// `spec.nodeName`, past the scheduler: the kubelet's own check is reached.
    Node,
}

/// A claim of `request` that the node refuses: the pod waits with a reason
/// containing one of `why`, and the claim is never Bound. `block`: a Block
/// claim.
async fn refused(env: &Env, api: &Api, name: &str, request: &str, why: &[&str], block: bool, pin: Pin) -> Outcome {
    let claim = if block { k8s::block_claim(env, name, request) } else { k8s::claim(env, name, request) };
    if let Err(e) = api.create(&k8s::pvcs(env), &claim).await {
        return Outcome::Infra(e);
    }
    let args = ["1".to_string(), BYTES.to_string(), "0".to_string(), u64::MAX.to_string()];
    let mut pod = if block {
        k8s::work_device(env, name, name, "sized", &args)
    } else {
        k8s::work(env, name, name, "sized", &args)
    };
    match pin {
        Pin::Selector => pod["spec"]["nodeSelector"] = serde_json::json!({ "kubernetes.io/hostname": env.node_name }),
        Pin::Node => pod["spec"]["nodeName"] = serde_json::json!(env.node_name),
    }
    if let Err(e) = api.create(&k8s::pods(env), &pod).await {
        return Outcome::Infra(e);
    }
    let pod_path = format!("{}/{name}", k8s::pods(env));
    let path = pod_path.as_str();
    let seen = k8s::until(within(env, Duration::from_secs(180)), || async move {
        let p = api.get(path).await?.ok_or_else(|| "the pod is gone".to_string())?;
        let phase = s(&p, "/status/phase");
        if phase == "Succeeded" || phase == "Failed" || phase == "Running" {
            return Ok(Err(format!("the pod reached {phase}: a {request} claim was given a volume")));
        }
        let status = format!("{}{}", s(&p, "/status/message"), k8s::waiting(&p));
        if why.iter().any(|w| status.contains(w)) {
            return Ok(Ok(format!("pod status: {status}")));
        }
        let mut evs = k8s::events_for(env, api, "Pod", name).await?;
        evs.extend(k8s::events_for(env, api, "PersistentVolumeClaim", name).await?);
        match evs.iter().find(|e| why.iter().any(|w| e.contains(w))) {
            Some(e) => Ok(Ok(format!("event: {e}"))),
            None => Err(format!("no reason containing any of {why:?} yet (pod {phase:?}{}; events: {evs:?})", k8s::waiting(&p))),
        }
    })
    .await;
    let claim = api.get(&format!("{}/{name}", k8s::pvcs(env))).await.ok().flatten();
    let phase = claim.as_ref().map(|c| s(c, "/status/phase").to_string()).unwrap_or_default();
    let _ = api.delete(&pod_path).await;
    let _ = api.delete(&format!("{}/{name}", k8s::pvcs(env))).await;
    match seen {
        Ok(Ok(why)) if phase != "Bound" => Outcome::Pass(format!("refused: {why}; claim {phase:?}")),
        Ok(Ok(why)) => Outcome::Fail(format!("the reason is given ({why}) but the claim is Bound")),
        Ok(Err(e)) => Outcome::Fail(e),
        Err(e) => Outcome::Fail(format!("a {request} claim is stuck without saying why: {e}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requests_round_to_the_class_above() {
        let fs = |q| class_range(q, false);
        assert_eq!(fs("1"), Some((0, MIB)));
        assert_eq!(fs("1Mi"), Some((0, MIB)));
        assert_eq!(fs("1048577"), Some((MIB, 16 * MIB)));
        assert_eq!(fs("17Mi"), Some((16 * MIB, 64 * MIB)));
        assert_eq!(fs("1500M"), Some((1024 * MIB, 4096 * MIB)));
        assert_eq!(fs("3.5Gi"), Some((1024 * MIB, 4096 * MIB)));
        assert_eq!(fs("600Gi"), Some((256 << 30, 1 << 40)));
        assert_eq!(fs("1Ti"), Some((256 << 30, 1 << 40)));
        assert_eq!(fs("2Ti"), Some((1 << 40, 4 << 40)));
        assert_eq!(fs("16Ti"), Some((4 << 40, 16 << 40)));
        assert_eq!(fs("20Ti"), Some((16 << 40, 64 << 40)), "an ext4 class since #149");
        assert_eq!(fs("1Pi"), Some((256 << 40, 1 << 50)));
        assert_eq!(fs("2Pi"), None);
        assert_eq!(class_range("20Ti", true), Some((16 << 40, 64 << 40)));
        assert_eq!(class_range("1Pi", true), Some((256 << 40, 1 << 50)));
        assert_eq!(class_range("2Pi", true), None);
    }

    #[test]
    fn a_case_above_the_node_is_a_refusal_check() {
        let case = |r: &str, block| Case { name: "x".into(), request: r.into(), block, device_at: None };
        // C2NR0Q2: a 1.8 TB slab publishes 1Ti.
        let max = Ok(("1Ti".to_string(), 1u64 << 40));
        assert!(too_large(&case("600Gi", false), &max).is_none());
        assert!(too_large(&case("1Ti", false), &max).is_none());
        let why = too_large(&case("4Ti", false), &max).unwrap();
        assert!(why.contains("class 4Ti") && why.contains("maximumVolumeSize 1Ti"), "{why}");
        assert!(too_large(&case("1Pi", true), &max).is_some());
        // Not known: every case runs as a size case.
        assert!(too_large(&case("1Pi", true), &Err("none".into())).is_none());
    }

    /// #495: pvetest1-3 published 0, and every size case passed as a refusal.
    #[test]
    fn a_node_that_takes_no_claim_is_not_a_refusal_check() {
        let max = |q: &str| Ok((q.to_string(), api::quantity_bytes(q).unwrap()));
        let why = no_room(&max("0")).unwrap();
        assert!(why.contains("maximumVolumeSize is 0") && why.contains("1Mi"), "{why}");
        assert!(no_room(&max("512Ki")).is_some());
        assert!(no_room(&max("1Mi")).is_none(), "the smallest class fits");
        assert!(no_room(&max("1Gi")).is_none());
        assert!(no_room(&Err("none".into())).is_none(), "not known: every case runs");
    }

    #[test]
    fn every_class_and_the_arbitrary_sizes_are_cases() {
        let c = cases();
        assert_eq!(c.len(), LADDER.len() + 7 + BLOCK_CASES.len() + 1);
        assert!(c.iter().all(|c| class_range(&c.request, c.block).is_some()));
        // Names are unique, and make valid object names.
        let mut names: Vec<String> = c.iter().map(|c| format!("sz-{}", c.name.replace('.', "-"))).collect();
        assert!(names.iter().all(|n| n.chars().all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '-')));
        names.sort();
        names.dedup();
        assert_eq!(names.len(), c.len());
    }
}
