# Changelog

## 2026-12-27

- **test:** `medium` no longer passes on a node that can give nobody a claim (#495). In December's four completed nightly runs the node published `maximumVolumeSize 0`, and 26 size cases passed as refusals with no claim made. The new `pvc-room` case fails there with the kubelet's own reason, and the size and overcommit cases are skips. What filled the nodes is mostly `ironprom-data`, which grows to nearly the whole data slab (ironprom#95), then the install probes' VM disks (stormcentral#1555).
- **feat:** A claim refused for room says how much the volumes it does not name add up to (`; 9 more 37Gi`), after the five largest (#495).
- **docs:** `docs/event-driven-design.md` says what the workload executor does and names the build that tested it (#487). It had said a CSI driver's registration wakes only the Pods that use the driver; it wakes every Pod. Two stale lines beside it are corrected: the worker count, and observation deadlines as still pending.
- **docs:** The README no longer states how long a 1 PiB ext4 template takes to format (#486). The numbers were measured on emulated drives in a build VM, with no run named; the README links stormblock's report instead. The time of an Event POST, also with no run named, is gone too.
- **test:** The nightly `medium` suite runs the golden version cases (#86): `nextnfs:<sha12>` not in the release runs on its own template, the release's tag on the pallet, and the version again with no fetch. They ran on request only, and every request so far met a machine that was down or on no passed release, so the feature has not been seen on a node yet.

- **fix:** No log fills its volume (#493, the owner's "rotate and delete logs"). forge1's `rustkube-node-logs` volume (53.5 MiB usable) was full at its 15:53 boot on 2026-12-26, and `kubelet.log` could not be written from 16:43. All of it was the kubelet's own log: stormd keeps files by count, and the image's limits (8 MiB, 3 rotations, 5 finished runs) allow 72 MiB. Nothing deletes for want of room, so it stayed full.
  - The kubelet now holds every node service's log directory, and `/var/log/pods`, under a cap (`log_cap.rs`, every 30 s): live files rotated by size and daily, 5 rotations and 5 finished runs per process, the oldest deleted first past `--node-log-max-size` (new, `40Mi`) or 75 % of the volume, and a WARN at 80 % used. A full volume is freed by the first pass.
  - `deploy/build-image.sh`: stormd's limits for this image are 4 MiB, 4 rotations and 4 runs, 36 MiB at most. The image test checks that they fit the cap.

## 2026-12-26

- **change:** An image the node lacks is demanded with `GET /v1/goldens/{image}?demand=true` (#341, for #492), not by minting a registry clone and deleting it. The clone was exported over NVMe/TCP to this node's host NQN, and nothing connected to it. Asking for that host's DH-HMAC-CHAP secret and TLS key there would have made the engine refuse this node everywhere without keys nobody kept. A pull now exports nothing and names no host. A golden whose build failed says why in the pull error. Needs stormblock-registry v0.58.0 (2026-11-07) or later.
- **docs:** #414 is verified on nodes and closed in the work plan: `pod-attach-stdin-once` passed in the nightly `medium` runs 4f0f3cc362, 2008b67176 (pvetest1), 2a62c2e1af (pvetest3) and 231a4f67a9 (pvetest2). No code change.

## 2026-11-27

- **change:** stormvm 319333d → 83a3f9a (#436): 60 commits, 17 of them fixes. These include qmp events kept while awaiting a reply, the ring arena reserved until an op is answered, disks detached only after the engine reports the exit, a snapshot's final sync bounded by its deadline, the console's serial session ending with its chardev, and aarch64 image URLs. It brings three kubelet changes with it:
  - **VM disk names (#474, stormvm#143, the owner's decision A).** A machine's disks are now `<ns>.<vm>.<disk>` (they were `<ns>.<vm>-<disk>`, where `web-data`+`root` and `web`+`data-root` were the same volume). A start looks under the new name first. An old-named volume is used only when its owner record names this machine (kind, namespace, name, and the uid when both have one). Otherwise the start fails with a `DiskOwnerRefused` Warning and nothing is made in its place. An unowned one is never given an owner automatically: an operator records it. The same rule covers the seed (an old-named seed is deleted only when it is this machine's), mirrored roots (`<ns>.<vm>.<disk>.mirrored`; a stop withdraws the old name only when it is this machine's), and the disk-move rediscovery after a kubelet restart (the old name with this machine's uid). A disk name with a dot is refused before anything is made. **Upgrade note:** a `storm.io/retain` VM's disks carry no owner record, so after this release they are refused until an operator records their owner.
  - **The plan's files written before the spawn (#468, stormvm#141):** an inline Ignition config is written as `<run_dir>/config.ign` (mode 0600) after the run directory is made, and removed when the spawn fails. Before, qemu was pointed at a file that did not exist.
  - **`Registration.serial_log_from` (#472, stormvm#149):** a restarted VM's boot is read from where its start found the serial log. The kubelet gets it through `Registration::of`; only two test literals changed.
- **fix:** The crash-loop backoff is saved on a node whose state root does not exist yet (#401). On forge1 (12.95), `/var/lib/kubelet/` was not there when the kubelet first wrote `crashloop.json`, so the write failed and #112's carry-over across a kubelet restart was silently off: the failure was logged only at DEBUG. The kubelet now makes the directory first. A save that still fails is logged at WARN the first time, saying the backoff is kept in memory only, then at DEBUG.
- **fix:** An exec that has reported its exit code is no longer held until its output pipes close (#402). On 12.95 (pvetest1) cilium-agent's postStart hook ended with code 0 in 110 ms. The kubelet then waited the full 120 s, called the hook timed out, and the container was killed (137). `exec_sync` (exec probes, lifecycle hooks, `crictl exec`) returned only at EOF on both stdout and stderr, which comes when *every* holder of a write end has closed it. Now both streams are read while the exec runs. Once the code is in, the output has 2 s (`EXEC_DRAIN`) to end, then what was read is returned with the code, with a warning saying the output was cut. `timeoutSeconds` still stops an exec that never ends. Upstream also ends an exec at its process's exit.
- **build:** `cargo clippy --all-targets -- -D warnings` passes on the whole workspace (#385, #386). `pkg/proxy` declares its `ebpf` feature (the placeholder dataplane in `src/ebpf.rs`, off by default; it also passes clippy with the feature on). The generated CSI module is not linted, as CRI's already was. Dead code is gone: `PodManager`'s second `api_post`/`api_put` (the live ones are `ClaimBinder`'s), `creating_statuses`, and `forget_containers_of`, which sandbox removal had outgrown (it refuses while containers remain); `csi_records` is test-only. Two tests no longer hold a std lock across an await. The `node_status` doc that had come loose is back on `merge_owned_conditions`. The rest are clippy's mechanical fixes, plus targeted `allow`s for complex types, long argument lists, the engine's `from_snapshot` verb and tonic's `Status`. No behaviour change.
- **fix:** A VMI's agent-key error names the guest's SELinux switch when that is what refused it (#405, the owner's decision B). On Fedora 44 (golden a6f8151cb8, pvetest3) qemu-ga answered `failed to create directory '/root/.ssh': File exists`: Fedora's policy keeps `virt_qemu_ga_t` out of ssh home files unless `virt_qemu_ga_manage_ssh` is on, and it ships off. As in KubeVirt, the guest turns it on in its own cloud-init (`setsebool -P virt_qemu_ga_manage_ssh on`), and the vendor's image is left as it is. `AccessCredentialsSynchronized` now adds that to the agent's words when it is refused `~/.ssh` ("File exists" or "Permission denied"). README and docs/status.md say so. **test:** the `golden` suite's agent VMI (`gold-agent`) sets the switch in `bootcmd`, as a user would, so `vmi-agent-keys` checks the kubelet's keys reach the guest.
- **test:** `kubelet-restart-attach` in the `csi` suite (#429), after `csi-kubelet-restart` passes. Before the kubelet is signalled, two `read-stdin` pods are made and Running: a terminal (`stdin`, `tty`) and a stdinOnce pipe. After the restart each must still be its first container (restarts 0), since a tty whose master only the old kubelet held would have hung up. Each is attached to through the restarted kubelet, whose console was taken back from the engine (66838de, stormpump#260). The tty gets `hello from attach` then `^D`, which a canonical-mode terminal turns into EOF; the pipe gets the line and then the client's stdin end. Each must Succeed saying `stdin-eof 18: hello from attach`. docs/csi.md: the kubelet restart with a CSI volume in use is now seen on a node (#334).

## 2026-11-26

- **test:** The `golden` suite deletes each VMI once its last case has run, instead of keeping all of them until `cleanup`. It first keeps a copy of the VMI for `vmi-start-control`, which judges those copies together with the VMIs still listed. The pod-network and agent VMIs go after the agent cases, the no-agent VMI after `golden-no-agent-fails`, and the source after `golden-sealed`. On pvetest2 (b4c3d8fd17) five VMIs held the node's memory, so `golden-clone-new-identity` stayed Pending and `vmi-kernel-outside-refused` was Unschedulable (`Insufficient memory`) instead of refused by the kubelet (#421).
- **test:** `vmi-direct-kernel` (#421) finds its CloudImage by `status.localName`. It looked for `status.golden == fedora-44-x86_64`, but vmimages writes `status.golden` as the registry's content name (`media-<sha12>`) and the VM's golden name in `localName`. So on pvetest3 (a6f8151cb8) the case skipped with "no CloudImage has golden fedora-44-x86_64" and could never run. `golden` still matches too.
- **test:** `medium` asks the runner for cluster reads of `pods` (#482). `node-services-namespaces` (#418) lists the node services' mirror pods across namespaces and got 403 on pvetest1 (b03b7929eb), because `test/requires.toml`'s `[medium]` did not name `pods`.
- **test:** `pod-attach-stdin-once` (#414) accepts the workload's own report. On pvetest1 (b03b7929eb, 14.07-flowsdn) the pod ended Succeeded and its log said `stdin-eof 18: hello from attach`, but inside the workload's JSON line (`{"detail": …, "ok": true, "workload": "read-stdin"}`). The verdict compared whole lines, so it failed a container that had read the line and then its stdin's end. It now takes a JSON line whose `detail` is that text and whose `ok` is true, as well as the bare line.
- **build:** The rustkube-node golden can be built from this repo (#480, stormcentral#1836: stage mode retired). `deploy/build-golden.sh rustkube-node OUT` (the `tree` contract) runs `deploy/build-image.sh`, which builds the tree stormcos's stage made (`deploy/build-goldens.sh` f7f7ccb, the "rustkube-node — the kubelet and kube-proxy" section and its stormdbase helpers). That is the workspace as static musl, `/stormd` and its applet links from the `stormd` input image (`GOLDEN_INPUT_STORMD`, or `STORMD_STATIC`; stormd is never compiled here), the mount points, `var/run -> ../run`, and stormd's config. The config is the stage's after `env_default_flag`, the same TOML apart from comments, with `APISERVER_URL` in `env_default`, the log limits and `STORMD_API_TLS`. The recipe also prints the two `@@SHIPS_WITH` lines. One change: `etc/kubernetes/mirror-namespaces.json` is stormcos's content (`deploy/node/projects.toml`), so the image no longer carries it, by the master's ruling for this move (rustkube#403, option A). stormcos supplies it (stormcos#1666). `deploy/test-build-image.sh` checks the tree on a build VM. Release goldens stay `component stage` until stormcentral mounts a tree's inputs (stormcentral#1846) and the row flips.
- **test:** `pvc-volume-metrics` in the `pvc` suite (#456, #469) reads the kubelet's `/metrics` while `pvc-volume-stats`' pod still holds its 64Mi claim (4 MiB written and synced). All six `kubelet_volume_stats_*` families, labelled `namespace` and `persistentvolumeclaim`, must be there. Capacity must be at least 64Mi and used at least 4 MiB. Available bytes must be within 1 MiB of the pod's own `statvfs`, and inodes and inodes free equal to it. #456's shipped proof read `/metrics` through an `api:` check, which parses every answer as JSON (stormcentral#1805). And no install leaves a container mounting a claim, so it could never hold. `k8s::kubelet_text` reads a text answer from the kubelet.
- **fix:** The node's stormd image is bound at `/.stormd` again (#465): the kubelet now sees `/.stormd` in a container's root. It looked at the root's mount, `/run/stormpump/roots/<container>`, through its own `/run`. That is a private bind of the node's (#379), so a root PID 1 mounted after the kubelet started was, from the kubelet's side, an empty directory. Every image read as having no `/.stormd`, and no container got the bind, silently. 14.06's static pods (etcd, kube-apiserver), images built for it, logged no bind. The root is now read in the first of PID 1's view (`/proc/1/root<mount>`), the plain path and `/hostroot<mount>` that is on the root's block device, as #379's claim fix does.
- **test:** the `golden` suite's `vmi-start-control` (#325) reads every VMI of the run as the kubelet timed its start (`storm.io/start-timing`). It passes when one reached Running with `control` (its control socket taking a connection) under 20 ms, and lists every `control` and `report`. The first VM of a pass waits on qemu's own bind (stormvm#123), so it is the fastest that counts. #325's shipped proof read the install's log, which never carries kubelet output, and on 14.06 no install VM goes through the kubelet, so it could never hold.
- **test:** `medium` checks on a node that an attach's stdin end closes a stdinOnce container's stdin (#414): `pod-attach-stdin-once`. A `stdin: true, stdinOnce: true` pod reading stdin to its end (new workload `/test read-stdin`) is attached over `pods/attach` with `v5.channel.k8s.io`. The test sends a line, then closes stdin alone (channel 255, stream 0). The pod must Succeed within 60 s, its log saying `stdin-eof <n>: <the line>`. #414's shipped proof read the install's log, which never carries kubelet output, and no install attaches to anything, so it could never hold. New: `Api::attach` and `ws_client_frame`, a masked client frame.
- **test:** `csi-kubelet-restart` (#334) runs again, and gates itself on the node. The `restart-kubelet` workload sends SIGTERM only to a kubelet whose root holds `/var/lib/kubelet/stormpump-runtime.json` (`/proc/<pid>/root`, from its hostPID pod). Only a kubelet with 6b9e6b9, which adopts its pods on a restart, writes that file. An older kubelet is left alone, because a restart would start every pod again and the restart pod with them, a loop. The case is then a skip saying `NOT ADOPTING` and why. The `KUBELET_RESTART_ADOPTS` switch is gone.
- **fix:** Node services' mirror pods are no longer deleted and made again on every pass (#378). On 14.06 the kubelet remade each of a node's mirror pods every ~1.5 s (pvetest3: 29 of them, `mirror <name>: its volumes cannot be patched in; making it again`). rustkube-apiserver's ServiceAccount admission added a `kube-api-access-*` token volume and its mount to each one, as it does for any pod. Upstream skips mirror pods; ours carry `storm.io/mirror`, not `kubernetes.io/config.mirror`. The kubelet's spec compare then never held, and the spec patch was refused. Mirror pods are now made with `automountServiceAccountToken: false`, which that admission honours. The service never runs in its mirror pod, so it uses no token. A pod made before this is remade once, without the volume, and then stays. This is also why #378's proof missed `stormcert-renew`: a read between a delete and the next create finds no pod.
- **test:** `vmi-mirrored-root` (#404) moved from the `golden` suite to a `mirrored` suite of its own, declared `topology = "two-node"` (stormcentral#1271). `golden` runs on one single-node machine, which has one storage node, so a two-copy mirror could only ever be skipped there. stormcentral now forms a two-node cluster record for the run: `stormcentral test run rustkube-node mirrored --tag <record>`. A cluster with fewer than two Ready nodes is `Infra`, never a pass, and the case deletes only its own VMI. No kubelet change.

## 2026-11-25

- **fix:** A plain `http` httpGet probe in the pod's network namespace reads the whole status line (#479, e353605dcd69). It made one read and parsed it as the line, so a response whose status line TCP delivered in pieces (`HT`, then the rest) failed a healthy container's probe, and enough of them in a row restarted it. It now reads to the first CRLF, EOF or 512 bytes, as the https path does, each read waiting only the time left before the probe's timeout (connect included), so a server sending a byte at a time fails the probe at its timeout instead of holding it.
- **docs:** #311 closed: on an X9 (server8, the same SMR drive as server7) a warm container start's `containers` step is 152-201 ms on 12.92 and 12.94, against the < 1.5 s target (it was 1.4-5.2 s on 12.61); the engines' clone, mount and spawn are now tens of ms. No kubelet change.

- **test:** `pvc-volume-stats` (#469) reads `/stats/summary` from the node's kubelet at its InternalIP (`:10250`) with the run's ServiceAccount token, not through `nodes/proxy`: stormcentral refuses a subresource in `cluster_read`, so `stormcentral test run rustkube-node pvc` was refused at 61d7d3d. The kubelet checks the token by TokenReview and does no SubjectAccessReview. `node_ip` moved from the metadata suite to `k8s.rs` for both.
- **feat:** `/metrics` serves `kubelet_volume_stats_available_bytes`, `_inodes`, `_inodes_free` and `_inodes_used` per claim, and `/stats/summary`'s `volume[]` carries `availableBytes`, `inodes`, `inodesFree` and `inodesUsed` (#469). A built-in claim is mounted by its container, in the container's mount namespace, so the kubelet asks the filesystem there: the container's pid from stormpump, its `mountPath` for the claim resolved under `/proc/<pid>/root` with `openat2(RESOLVE_IN_ROOT)` (an absolute symlink in the image cannot lead to a host path), then `fstatvfs`, the numbers `df -B1` and `df -i` show. A path that is not a mount point gives nothing, so the container root's sizes are never reported as the claim's. With no running container mounting the claim, or under the CRI runtime, the four are absent. `capacityBytes` and `usedBytes` stay the engine's (#456).

## 2026-11-24

- **fix:** An `https` httpGet probe run in the pod's network namespace does a real HTTPS GET (#452). It only opened a TCP connection: no TLS handshake, no request (so none of its `httpHeaders`), no status, so a server answering 500, or a port with no TLS on it, passed. The connection is now made on a thread in the netns (as the gRPC probe's, #443), then TLS runs over it with any certificate accepted (upstream's prober skips verification, as the host path does; the handshake's signatures are still checked), the probe's GET goes with its headers, and 200–399 passes.
- **test:** A `versions` suite (#86, on request: `stormcentral test run rustkube-node versions`) checks on a node that an image tag selects a golden version: a pod of `nextnfs:<sha12 not in the release>` runs on a clone of `component-nextnfs-<sha12>` fetched from forge, the release's tag runs the pallet again, and the version again starts with no fetch. The release's build is read from the node's `/etc/stormcos/release/manifest.json`; `RUSTKUBE_NODE_TEST_GOLDEN_VERSION` names the version, else the first known nextnfs build that is not the release's.

## 2026-11-23

- **chore:** `.gitleaks.toml` at the repo root allowlists the two WebSocket handshake nonces the nightly secret scan read as API keys (#473, stormcentral#1679): RFC 6455's sample `Sec-WebSocket-Key` in the kubelet's upgrade tests and the test client's. They are nonces, not secrets. The allowlist is two anchored regexes for those exact values, nothing else.

## 2026-11-22

- **feat:** The release's one stormd is bound read-only at `/.stormd` in every stormpump container whose image has that directory (#465, stormcos#822 phase 2, the contract in stormcos `docs/STORMD-SHARED.md`). The kubelet looks in the container's own root after PID 1 mounts it: `/.stormd` there as a directory (not a link or a file) gets a read-only bind of the node's stormd image, which is where the node's mount list (`/etc/stormblock/mounts`, else the command line) mounts the volume `stormd` (`/pallets/stormd` on stormcos 6db1d05), else `/pallets/stormd`. Images without `/.stormd` get no bind. A pod volume at `/.stormd` is kept instead. A node whose stormd image has no `bin/stormd` gets no bind and a warning naming the path, and the container starts as before on its image's own `/stormd` (phase 1 images still carry it). The bind counts toward stormpump's mount limit (#439). CRI runtimes are unchanged.
- **feat:** The kubelet serves `/logs/`, so `oc adm node-logs` works through the apiserver's `nodes/{name}/proxy` (#198, rustkube#108). `GET /logs/journal` (what `oc adm node-logs <node>` asks) is the node services' journal. stormcos has no journald, so it is every node service's own log merged in time order: a stormd service's finished runs, rotations and live file per process, and, for a service PID 1 runs directly, its runs from `assets.json`, placed at their run's start because those lines carry no time. Lines are written as journalctl writes them, `short-precise` by default as upstream's NodeLogQuery, or `short`, `short-iso`, `short-iso-precise`, `short-unix`, `cat`, `json` (`-o`). `-u <unit>` (oc's `unit=` and `query=`) names a service, or a stormd process such as `kubelet`; an unknown unit is a 404 that lists the services. `--since`/`--until` take journalctl's forms. `--boot 0` is since the host booted; other boots are refused, as stormd's logs record none. `--grep`, `--case-sensitive` and `--tail` (up to 100000) apply too. `GET /logs/` lists the host's `/var/log` and each service's stormd log directory, in the HTML form Go's file server writes and oc parses, and `GET /logs/<path>` sends a file (`oc adm node-logs n1 --path=fastetcd/etcd.log`). `..` is refused, and no symlink leads out of its directory. The routes are behind the same bearer-token check as the rest of `:10250`; per-subresource authorization is #180.

## 2026-11-21

- **feat:** `/metrics` serves `kubelet_volume_stats_capacity_bytes` and `kubelet_volume_stats_used_bytes`, labelled `namespace` and `persistentvolumeclaim`, for each claim a pod on the node mounts (#456, sc#151). These are the series `oc adm top persistentvolumeclaims` reads. They are rendered at scrape time from the same engine sizes as `/stats/summary`'s `volume[]` (#372): the volume's virtual size (the claim's bound capacity) and the bytes it holds. There is one series per claim, and a claim no longer mounted drops out. A claim with no sizes (another CSI driver's, #223) has no series.

- **BREAKING:** `--runtime native` is retired and the kubelet's default runtime is `stormpump` (#442, 3d780a09c92c). The libcontainer runtime never gave a container its image: its OCI spec named a rootfs (`<pod-uid>-<name>/rootfs`) that `create_container` never made (it made an empty one under a `ct-…` directory), no layer was unpacked, the spec had no namespaces (so a container never joined the sandbox's netns), the image's Entrypoint/Cmd/Env were never read, and its pull returned `Ok` when skopeo failed. It was only the CLI's default; stormcos passes `--runtime stormpump`. `native` is now an unknown value, as `vm` has been since #13. `NativeRuntime`, `NativeImageService`, the CRIU checkpointer and the libcontainer/oci-spec dependencies are removed.
- **fix:** stormpump's migration service is evacuation (#442). It was a fresh `NativeRuntime`, which looked each pod up in its own sandbox map, always empty under stormpump, so a checkpoint could never be made. A `rustkube.io/migrate-action` on a stormpump pod now ends `checkpoint-failed` with `stormpump pods move by evacuation: no checkpoint`.

## 2026-11-20

- **fix:** A readiness probe changes a container's Ready only after `successThreshold` successes or `failureThreshold` failures in a row (#460, cd264eea6874). Each readiness result was taken at once, so with `failureThreshold: 3` one failed probe took the pod out of its Services' endpoints, and with `successThreshold: 3` one pass put a recovering container back in. Now the last result and how many times in a row it came are kept per container, as upstream's prober does. A result of the other kind starts the count again. The count is forgotten with each new run of the container. Defaults are upstream's: 1 success, 3 failures.
- **fix:** An attach's stdin ending closes a `stdinOnce` container's stdin on stormpump (#414). `kubectl attach -i` delivered the data, but when the client's stdin ended (v5's close of channel 0) the container's stdin stayed open: the attach copier stopped and left the kubelet's write end open, and the engine kept another copy of it (#429). So the process never read EOF, and the attach waited until the container ended on its own. Now `stdinOnce` is carried from the pod spec (also to CRI-O/containerd as CRI's `stdin_once`). When an attach's stdin ends on such a container, the kubelet drops its end and, without a terminal, withdraws the kept `console/<id>` deposit, so the process reads EOF. Later attaches send nothing, as upstream. The closing is recorded, so a restarted kubelet does not refuse an attach as if the stdin were lost with it. With a terminal only the kubelet's input end goes: closing the master would hang the terminal up. Without `stdinOnce` the stdin stays open for the next attach.
- **fix:** An incremental VM backup is diffed only against an earlier backup to the same store (#458, 59fb97c4517b). The base was the VM's newest done backup on the node, whatever store it went to. After a VM's `storm.io/backup-to` changed from one store to another, the first backup to the new store was shipped as a diff against a point that store never had. It could then fail to transfer, or be a point that cannot restore, because its unchanged blocks were never copied there. The base is now taken by the store each backup went to (its `storm.io/backup` status's `store`, else its `storm.io/backup-to`), so the first backup to a store is a full copy. When a backup is done, only the older node groups of that store are released: each store's newest backup stays on the node as that store's base until a later backup to it is done.
- **fix:** A claim's grow is not stranded by a failed read (#457, 571e7c23b8e4). When a built-in claim's GET failed after its retries (a 500, a timeout, a body that did not decode), the resize pass skipped the claim without asking to run again. With no other claim to work on, nothing came back to it until an unrelated Pod or PVC event. Only a 404 (the claim is gone) is skipped now. Any other failure runs the pass again in 10 s. So does a claim whose engine volume is missing from the engine's listing, while the claim still asks for a grow or a filesystem resize.
- **fix:** A VMI whose disk move ended `unknown`, or was left half switched, is not started cold on its source (#454, 15521beacabe). Such a record was left out of the disks a start attaches by their copy, so after a node restart with no machine to adopt, the start attached the original volume by name. The guest may have written the copy after the cutover, so booting the source could expose stale data and give the disk two histories. A start now waits, saying why:
  - `unknown`: until a person sets the disk's `state` in `storm.io/disk-moves` to `moved` (the copy) or `failed` (the source);
  - `switching`: stormstorage is asked. A migration still `synced` or `copying` was never cut over, so the start goes on with the source. Any other state is treated as `unknown`, and one that cannot be read is asked again;
  - `switched` or `moved` with no copy recorded: nothing to attach.

  A person's `moved` or `failed` on the VMI now replaces the kubelet's own kept `unknown` or `switching` record for that migration, so the answer takes effect without a kubelet restart.
- **feat:** A static pod's mirror names the engine volume each of its hostPaths is on (#395). etcd keeps its data at `hostPath: /data/fastetcd`, and its mirror pod named no volume, so the etcd data was on no pod (#372 covered claims and node services only). When a static pod's hostPath is resolved, the kubelet follows the host's symlinks in the path (stormcos's `/data` is a link to `/d`, so `/data/fastetcd` is the volume mounted at `/d/fastetcd`), reads the engine's volume listing once, and takes the volume mounted at that path or at the deepest directory above it (by path component). A volume mounted at `/` and a path on no listed volume name nothing. The mirror is patched with `storm.io/volume.<name>` = that volume's id once it lacks it; `spec.volumes` already carries the hostPath. A hostPath has no `/stats/summary` `volume[]` entry: its sizes would be the whole volume's.
- **fix:** A static pod's mirror is retried until it is made (#451, 0fe4626f9a31). Mirrors that waited for the Node, and mirror creations or deletions the API refused or did not answer, were only logged. The pass still counted as a success, and the pod loop waits for events, so on a quiet node a mirror missed on first boot (the Node not registered yet) or after an apiserver outage could stay missing or stale for good. Such a pass is now marked failed and retried on the worker's backoff (up to 30 s), and the Node's registration starts a pass at once.
- **fix:** A static pod is woken only once its new mirror is where its status is written (#451, b964ad47dae7). A created mirror was recorded only after every creation in the pass had finished, but its static pod was woken at once. With several static pods, the worker could run during the next creation, find no mirror and write no status; the later Pod watch did not wake it again. Each created mirror is now recorded before its pod is woken, and a mirror that first appears in the API's list, or comes back with another uid, wakes its static pod too.
- **fix(test):** The `csi` suite deletes every consumer pod, and waits for each to be gone, before it deletes the test driver (#450, 0815c3f20819). `csi-deregistered` ran while `csi-reader` (and, after a passing restart case, `csi-reader2`) still existed: a finished pod keeps its CSI publication until it is deleted, and once the driver was gone the kubelet could not unpublish it, so cleanup timed out with terminating pods and mounts left behind, and the PV and CSIDriver were never deleted. Cleanup on a failed run follows the same order. A consumer that does not go fails `csi-deregistered` and the driver is left for cleanup.
- **fix:** A VMI's `storm.io/resume-state` can no longer name a volume that is not its own restore's saved memory (#449, 5dba1ccb44f2). The kubelet took the annotation's volume and restore as written: it looked the volume up on the node's engine by name, attached it with its own credentials, and deleted it after the resume or on a failed attach. It also wrote the outcome to whatever restore was named. Anyone who could create a VMI could have another workload's volume detached and deleted. Now, before anything is attached:
  - the restore must be in the VMI's namespace, exist, restore the VMI's own VirtualMachine and still say `storm.io/memory: pending`;
  - the volume must be exactly that restore's state name;
  - the engine's record of the volume must be owned by that VirtualMachine (kind, namespace, name and the VMI owner's uid), or be unowned only when the VM keeps its disks.

  Anything else is a cold boot with nothing attached, deleted or reported. A restore is told only once it has been verified.
- **fix:** A guest resuming from saved memory whose unpause is refused is asked again until the 10-minute deadline (#449, ec3bbd2a528a). One refused unpause used to end the resume at once: the state volume was given back and the restore said `cold-boot`, but the machine was neither stopped nor started again. A transient control-socket failure could leave the guest paused for good. A resume given up now stops the machine first; only once it has stopped is the resume finished, the restore told and the VM started cold. A refused stop keeps everything and is retried.
- **fix:** A disk move's migration is not lost when its record cannot be written (#449, 0eccd916ccf5). The record naming a migration just started was kept only if the VMI patch succeeded. After a failed write the next pass started another copy, or failed because one already held the source. The kubelet now keeps the record whether or not the write succeeded, and writes it again on the next pass. Before a start it asks stormstorage for a copy of the volume already running: one to the same node is carried, a failed one is aborted, and one elsewhere refuses the move, naming it.
- **fix:** A disk move is `moved` only once its guest runs (#449, e2198b663261). If all three unpauses after the switch failed, the move still retired the source and said `moved`, so nothing retried the unpause. A kubelet restarted between the switch and the unpause did the same. The move now stays `switched` with `resume: true` until the machine reports that it is running. Each pass, and restart recovery, asks the machine and unpauses it if needed, and only then retires the source. The reason stays in `message` until then (a new `Hotplug::paused`, from the machine's status).
- **fix:** The `fsGroup` walk of a claim's filesystem changes the root last (#448, 5bcb74c7d170). It changed the root before the entries under it. So a walk that failed or was cut short left the root looking right, and with `fsGroupChangePolicy: OnRootMismatch` every later start skipped the walk: the pod's group could not reach the files it never got to. Each directory, the root included, is now changed only after everything in it, and a retry walks again.
- **fix:** The `fsGroup` walk cannot be led out of the volume by a symlink (#448, 9db8782b9019). It went by path: it checked an entry, then listed it, chowned it and chmodded it by name. The chmod followed symlinks, and each call resolved every directory above again. A pod already using the claim could swap an entry, or a directory above it, for a symlink between the check and the change. The privileged kubelet would then change files of the node. The walk now opens the root once and every entry from its parent's descriptor by its own name, with `O_NOFOLLOW`. Changes are made through the entry's own descriptor (`fchown`, `fchmod`, or `/proc/self/fd/N` for a non-directory opened `O_PATH`). A directory replaced between its check and its opening is refused. Symlinks are still left alone, and a device or fifo is never opened for I/O.
- **fix:** A VM restore no longer takes a failed VMI lookup as proof that the VM is stopped (#444, f948ce2ee55f). The stop-before-restore check treated any answer that was not the VMI as "no VMI". A 500, a 403, a timeout or a body that was not JSON let the restore make the claims and point the VM at them while the guest might still run on its old disks. Only a 404 counts as stopped now. Any other answer leaves the restore waiting, saying "cannot tell whether VirtualMachine … is stopped", and the next pass tries again.
- **feat:** `kubectl attach` reaches a `tty: true` / `stdin: true` container on stormpump after a kubelet restart (#429). The console's own end (its pty master, or the write end of its stdin) was a descriptor only the kubelet process held, so it closed with that process: attach was refused, and a terminal's session could hang up. At start a copy is now deposited with the engine as a kept deposit (stormpump#260), `console/<container id>`; when a restarted kubelet adopts the container it takes the copy back (`DEPOSIT_TAKE`) and rebuilds the console from it, output into the log and to each attach as before. The kept copy is withdrawn when the container is removed. Spoken by number on the attach socket (tag `0xFE`, op 11), as `DEPOSIT_WITHDRAW` already is: the stormpump pin cannot move ahead of stormvm's. On an engine older than #260 nothing is kept and attach after a restart is still refused, saying so.

- **fix:** An `httpGet` probe sends its `httpHeaders` (#443, bb0746994c84). They were read nowhere, so a probe that needs an `Authorization` header or a virtual host's `Host` got a 401 or the wrong site, and a healthy pod was marked unready or restarted. Both paths now send them in order, a name given twice twice: from the host (reqwest) and inside the pod netns (the raw HTTP/1.0 request). A `Host` header replaces the URL's. `User-Agent: kube-probe/1.36` and `Accept: */*` are added unless the probe sets them, as upstream. A name or value holding a CR or LF fails the probe, naming it. An `https` probe in the pod netns is still a connect only (#452).
- **fix:** A `grpc` probe calls `grpc.health.v1.Health/Check` (#443, ff200a3eb18a). It was a TCP connect, so a server answering `NOT_SERVING`, one without the health service, or a listener that does not speak gRPC kept its pod ready and escaped its liveness probe. The call carries the probe's `service` (empty when unset), is bounded by `timeoutSeconds`, and passes only on `SERVING`. Any other status and every RPC error fails, naming it. In the pod netns the connection is made on a thread inside it and handed to the gRPC client. `proto/grpc/health/v1/health.proto` is vendored from grpc-proto.
- **fix:** kube-proxy (iptables) programs `sessionAffinity: ClientIP` (#441, 3394445b5e43). It was parsed and then ignored, so a client's new connections went to any backend, and a change of affinity alone changed no rule. As upstream: each endpoint's chain records the client with the `recent` match as it DNATs it. The service chain, before the random choice, sends a client seen within `sessionAffinityConfig.clientIP.timeoutSeconds` (default 10800) back to that endpoint. The packaged kube-proxy is still not started in any stormcos edition (#145, #155).
- **fix:** A stormpump container with more mounts than the engine takes (16, `stormpump::spec::MAX_MOUNTS`) is refused, not cut (#439, 15b9a83130c8). Both the spec's mounts and the volumes handed at spawn were cut to the limit together, so the engine saw a consistent spec and the container started without its last mounts: the ServiceAccount token, resolv.conf, or a claim whose writes then went to the disposable root. It is now `CreateContainerConfigError` before anything is made, naming the count and every path. stormpump#278 asks the engine for a higher limit; the kubelet takes the engine's constant, so it follows at the next bump.
- **fix:** `runAsNonRoot` is enforced on the CRI path (#438, 1435d062f12a). It was checked only on stormpump, so on CRI-O/containerd a pod with `runAsNonRoot: true` and `runAsUser: 0`, or a root image, started as root. Before `CreateContainer`, the kubelet now checks `runAsUser` if given, else the image's user from ImageStatus. UID 0 is refused, as is an image naming no user (root) or one whose user is a name that cannot be checked. The refusal is `CreateContainerConfigError`, as upstream. `allowPrivilegeEscalation: false` (b5b60b0a92c0) already reached CRI as `no_new_privs` (since #118) and is unchanged.
- **fix:** A claim move never starts a second copy of its volume (#437, 0417958a2e64). The migration's ID was written to the PVC only after the start, and a failed write was ignored. The next pass then saw a fresh request and started again; stormstorage refused, since the volume was already being copied. So the move was marked failed, and the first copy ran untracked with its target allocated. A kubelet restart in that window did the same. Before starting, the kubelet now asks stormstorage (`GET /api/v1/migrations`) for a live copy of the volume. One to the same node is recorded and carried. One to another node is refused, naming it. A failed one is aborted before a new one starts. A write that fails is retried, and the copy is found again on the next pass.
- **fix:** A container's `hostPort` reaches the pod's sandbox (#437, 2eee3c8b1cb1). The sandbox's port mappings were always empty, so a pod asking for a node port ran with nothing forwarding it. On the CRI path the runtime now gets them. On stormpump they go to the default network as CNI `runtimeConfig.portMappings` (protocol lower-case; extra networks never get them), on ADD and DEL. A network whose chain has no plugin with that capability refuses the ADD and names itself; Cilium and flowsdn serve hostPorts from the Pod object, so their chains count. A hostNetwork pod has none.
- **fix:** Container restarts (#437).
  - A restart waits until the old container is confirmed stopped and removed (1e8f97747676). Both errors were ignored, so a busy or briefly unreachable runtime could leave the old process running beside its replacement, with the same volumes and ports.
  - The replacement's ID is recorded as soon as it is created (12e774c42aec). A start that fails or times out stops and removes it; one that cannot be removed then is removed by the next try before anything else is made. Before, each failed start left an untracked container (possibly running) and a new root.
  - A restarted container's startup probe runs again, and it is not ready until it passes (6735237ca645). The first run's pass was kept, so a slow replacement met its liveness probe at once.
  - A restarted container keeps the kubelet's `/etc/resolv.conf` (6c156be85e7f): start and restart now build mounts in one place (`container_mounts`). On stormpump every restart is a fresh root, so a restarted container lost cluster DNS.
- **fix:** A startup or liveness probe that gives up stops the container, and its restart policy decides what follows (#437, c57f2ce7c38d). Under `restartPolicy: Never` it stays terminated; before, it was always recreated, so a Job's container could run twice. Always and OnFailure still restart it, and native sidecars always do.
- **fix:** `volumeMounts[].subPath` and `subPathExpr` bind the path inside the volume, not the whole volume (#437, 0f6ec9a72d6c). A ConfigMap key at `/etc/app.conf` binds that one file, and a directory of an emptyDir or hostPath is made if it is not there. A subpath that leaves its volume or goes through a symlink is refused with `CreateContainerConfigError`, and so is one missing from a ConfigMap/Secret/projected volume. `subPathExpr` expands `$(VAR)` from the container's env. A subPath on a claim filesystem the engine mounts from its device is refused until stormpump can bind a directory of one (stormpump#274).
- **fix:** ConfigMaps and Secrets reach a container as they are in the API (#437).
  - A Secret's value is written byte for byte (dc6872a9854f). It went through a lossy UTF-8 conversion, so a keystore's 0xff became U+FFFD.
  - A configMap or secret volume's `items` select and rename keys, with their `mode` and the volume's `defaultMode` (1f318a543243). A key no longer selected is removed at the next write. Before, every key was written under its own name.
  - A missing ConfigMap, Secret or selected key is a wait unless its reference is `optional`, and an apiserver that refuses or does not answer is always a wait (e635cb20b82e). A volume waits as `FailedMount`; an env reference is `CreateContainerConfigError`. Before, the pod started with an empty volume or without the variable. kube-api-access's `kube-root-ca.crt` still falls back to the kubelet's CA where the cluster has not published it.
  - `envFrom` is read (699efd7029fe): every key of a `configMapRef`/`secretRef` under its `prefix`, and `env` overrides what it imports. An `env` entry with neither `value` nor `valueFrom` is set, empty. A ConfigMap's `binaryData` is read too.
- **docs:** `docs/status.md` and CLAUDE.md audited against main ff31f8f and `git log --since=2026-11-13`: rows for PVC growth and snapshots (#379), lifecycle hooks (#374, #393), helper containers (#378), mirror namespaces (#418), real-time pods (#430), the guest agent and pod-address checks (#405, #426), the #428 hardening, `--stormblock-ca` for stormvm (#318) and the VM maintenance loop (#381, #383); #429 listed as a limitation. Every flag and environment variable in the code is in README or `docs/configuration.md`.
- **feat:** A node service's mirror pod has one container per stormd helper process (#378, stormd#75). Every process stormd marks `helper` (a log shipper, a renewing cert client; stormd#80 reports the flag) is a container after the service's. Each has its own status, `storm.io/instance.<process>`, and `volumeMounts` for the goldens stormd presents to it (read from stormd's `GET /api/v1/volumes`; inline read-only volumes of the built-in driver). The pod is Ready when every container is. Until a process is marked, every service keeps one container.
- **docs:** Real-time nodes carry no `stormpump.io/realtime:NoSchedule` taint (#430, option A, decided 2026-11-20): the isolated cores are guarded by the `stormpump.io/isolated-cores` resource and the engine. A taint would stop a single-node cluster from scheduling its own pods.
- **feat:** Real-time pods on stormpump (#430, stormpump#252), and `runtimeClassName` honoured (#204).
  - `runtimeClassName` resolves to its RuntimeClass's handler; a missing one is a wait. The CRI path passes the handler on, and a runtime that does not serve it refuses the pod instead of running it unconfined.
  - A `realtime-soft`/`realtime-hard` pod's containers holding `stormpump.io/isolated-cores` get `Demand::Exclusive` and `Sched::Fifo`/`RoundRobin` from the `stormpump.io/realtime` annotation, checked before the sandbox. `realtime-hard` without PREEMPT_RT is refused (`RealtimeRefused`).
  - The Node advertises its isolated cores and labels `stormpump.io/realtime` and `kernel.stormpump.io/preempt`.
  - New `realtime` test suite and `rt-view` workload.
- **fix:** `--stormblock-ca` now reaches stormvm's engine clients too (#318, stormvm#110): VM snapshot (and its CSI group), restore, the golden and backup calls, and the console's `snapshot`. Those read only `STORMBLOCK_CA_FILE`, so a CA given as the flag never reached them; against an `https://` engine with that CA they failed closed. The kubelet now puts the flag's file in that variable before its runtime starts. stormvm 319333d already carries the setting (59dc498), so no bump was needed.
- **fix:** A kubelet restart on stormpump adopts the pods it was running instead of starting every one again (#334). The runtime's sandbox and container records lived only in memory, so a restarted kubelet listed nothing. It started each pod a second time and left the first set unsupervised; on a cluster join this crash-looped Cilium's agent. They are now written to `/var/lib/kubelet/stormpump-runtime.json` after each change, with their engine handles and the boot id. A restarted kubelet of the same boot reads them back, asks the engine which workloads ended meanwhile, and adopts the pods with the same container ids. Attach to a terminal the old kubelet held says it closed with it.
- **fix:** A claim move whose cutover answer is lost is no longer marked failed on its old node (#428, finding e4aaa109678b). Any cutover error used to abort the move, though stormstorage may already have cut over: the abort was then refused and nothing retried, or the move was reported failed while the target held the data. The migration is now read again after the error. Cut over or completed goes on to retire the source and repoint the PV; still in sync with a transient error is asked again next pass; only a real refusal while in sync aborts.
- **fix:** A golden sealed from a VM is never deleted because its last status write failed or the kubelet restarted (#428, finding dbdab3f85f46). The engine seals before `Sealed` is written. A restart then found `Sealing` with the copy's id and deleted that copy, the finished golden. Now the engine is asked first. A sealed copy is finished as `Sealed` (digest read again), and an engine that does not answer removes nothing. A `Sealed` write the API refuses is kept and written again on every pass.
- **fix:** ConfigMap, Secret and projected volumes mount read-only whatever `volumeMounts.readOnly` says, and the kubelet writes their files (keys, the ServiceAccount token, `ca.crt`, `namespace`) without following symlinks (#428, finding 551d194231b5). A container running as root could replace a key with a symlink; the kubelet's next write, on a restart or a token refresh, followed it, possibly to the node through `/hostroot`. Each file now goes to a new file made with `O_EXCL` and is renamed over the key. A key's path with `..`, an absolute path or a symlinked directory is refused (`api_files.rs`).
- **fix:** A CNI plugin type must be a plain file name in a CNI bin dir (#428, finding 547a888e434e). A NetworkAttachmentDefinition's `type` was joined to each bin dir unchecked, so an absolute path or `../` ran any executable the kubelet could see. Such a type is now refused before lookup and nothing runs.
- **fix:** A pod-network VMI on flowsdn answers its pod IP (#426, stormvm#138). stormvm → 319333d. flowsdn's CNI pins the pod gateway with a permanent neighbour entry and its datapath answers no ARP, and stormvm's bridge binding lost that entry when it moved the pod's address to the guest: the guest's ARP for its gateway went unanswered, so it received connections and could reply to none (golden run 4d7e677e89 on pvetest2: TCP in 0→90, retrans 80, gateway neighbour INCOMPLETE). stormvm now reads the gateway's MAC before taking the CNI interface down and its DHCP responder answers the guest's ARP for the gateway with it. The kubelet records that MAC with the lease (`LeaseRecord.gateway_mac`), so a guest adopted after a kubelet restart is still answered; a record from before has none, and its guest's ARP stays unanswered until the VMI restarts. The bump also brings stormvm#131's NIC bandwidth caps.
- **test:** the `golden` suite's `vmi-pod-network` says which way the packets are lost (#426). Run 2aa5de7dc7 on pvetest2 (flowsdn): the guest holds its pod IP, and a pod's connect to it on port 22 timed out. The guest now prints a line on its console every 5 s: its default route, whether the gateway answers a ping and its neighbour entry, its TCP counters (passive opens, segments in and out, retransmits, checksum errors), its NIC's packet counters and whether sshd listens. A failure quotes the line from before the connect and from after it.
- **fix:** A VMI's guest is asked again after the pass that started it (#405). On stormpump a VMI's worker waits for an event or a deadline (#101), and the pass that starts a machine set no deadline. The guest agent poll (`absorb_ends_for`) runs before the start in that pass, so it did not see the machine, and nothing about a booting guest is an event (the finalizer patch is not a change of intent). So a new VMI's guest was never asked: no `guest-ping`, no agent-propagated ssh keys, and `AccessCredentialsSynchronized` stayed at the start's `waiting for the guest agent to answer` for good. Golden run 2aa5de7dc7 on pvetest2 showed the agent answering on the node's socket the whole time. The machine's first look is now 2 s after its start, and each look after it sets the next, as before.
- **test:** the `golden` suite's probe pods (`vmi-agent-answers`, `vmi-pod-network`) say what the workload printed (#405, #426). They read only the termination message, which the kubelet reports only when the runtime gives one (#162), so run a31775e9fc on pvetest2 got `the probe said: ` and an empty connect result. Now the message, else the last line of the pod's log, else its phase.
- **feat:** A pod-network VMI whose guest never took its pod address is said, not hidden (#426). A VMI's status reports the pod IP from the start, so a Running VMI looked reachable when no pod could reach it (stormcos_qa medium 2a7f7e5065 on pvetest2, flowsdn: EHOSTUNREACH). The tap of a bridge-binding NIC is now watched, as host-bridge NICs' are. If the guest has not been seen with its pod IP (no lease, no traffic) 60 s after the start, the VMI gets a Warning event `PodAddressNotTaken` naming the address, the MAC and the interface, once per machine.
- **test:** the `golden` suite's `vmi-pod-network` (#426, #88). A VMI on `pod: {}` prints its IPv4 addresses on its console, then a pod on the node connects to the pod IP its status reports, port 22. A failure says whether the guest got its lease, how the connect failed, and the VMI's events. New workload: `/test tcp-connect <ip:port> <secs>`.
- **test:** the `golden` suite no longer stops when vmimages' VirtualMachineGolden CRD is not served (run 6986230043 on pvetest2 ran nothing). Only the golden requests need it; the VMI cases (#404, #405, #421, #426) run, and `golden-crd` says the requests were left out.
- **fix:** A VMI's guest agent counts as up when it answers `guest-ping` (#405). It used to count only when `guest-network-get-interfaces` answered within 2 s. So an agent that refused or did not answer that one command read as no agent, for ever: agent-propagated ssh keys were never sent, and `AccessCredentialsSynchronized` stayed `waiting for the guest agent to answer`. The addresses are asked only once the ping answers. While the agent does not answer, the condition says why in the agent client's words (`waiting for the guest agent to answer: <error>`).
- **test:** the `golden` suite's `vmi-agent-answers` and `vmi-agent-keys` (#405). A VMI with root's key through the agent boots. A privileged pod with its run directory as a hostPath asks the node's agent socket for `guest-ping`, `guest-info` (the agent's version, and whether the commands the kubelet uses are enabled) and `guest-network-get-interfaces`, and reports what each said. The VMI's `AccessCredentialsSynchronized` must then be True within 180 s. New workload: `/test qga-probe <socket>`.
- **feat:** Direct kernel boot from the golden's own kernel (#421, stormvm#111 option A, vmcloud-image-operator#62). stormvm → a84d915 (`storm.io/initrd`, rendered as qemu `-initrd` and cloud-hypervisor `--initramfs`; no Cargo changes besides the rev). No mount is added: the issue expected the hypervisor to get ENOENT on `/data/vmimages/boot/…`, but the machine's spec runs in the node's mount view (`Root::Inherit`), where vmimages' data is mounted. What the hypervisor may read there is now limited. `storm.io/kernel` and `storm.io/initrd` must be absolute, plain (no `..`) and under `--vm-kernel-dirs` (`VM_KERNEL_DIRS`, default `/data/vmimages/boot`), checked at every machine start (a VMI's, a migration target's, a restore's). Otherwise the start fails, saying why. Before, any host file named as a kernel would have been read into the guest.
- **test:** the `golden` suite checks direct kernel boot on a node (#421): `vmi-kernel-outside-refused` (a VMI naming `/data/stormcert/ca.crt` as its kernel never runs, and its status says why) and `vmi-direct-kernel` (a VMI booted from its CloudImage's `status.boot` prints a machine-id with no OVMF or grub on its console; a skip while vmimages publishes no kernel for the golden on the node). The suite reads `cloudimages` (`test/requires.toml`).
- **feat:** A VM disk on a stormstorage mirrored volume filled from its golden (#404, stormstorage#113 option B'). The VMI annotation `storm.io/mirrored-disks: {"root": 2}` makes the golden's disk stormstorage's `<ns>.<vm>-<disk>.mirrored` (`from_golden`, raid mirror, `prefer_node` this node), not a local clone. The start waits, saying the bytes left, until `seed.state` is `done`. The volume is then served to this node's host NQN (`export/hosts`) and attached through the node's stormblock, by peer attach (stormblock#328) when the head is elsewhere. A later start on any node boots from it. A stop withdraws the host. Once its VM is gone and it serves no host, the sweep deletes it through stormstorage; the engine's sweep leaves its legs alone. Needs `--stormstorage`; a request naming a disk that is not a golden's fails the start saying why. `status.volumes[]` gives such a disk `mirrored {volume, copies}`. The `golden` suite's new `vmi-mirrored-root` boots one and checks it (a skip where the kubelet has no stormstorage).
- **perf:** A VMI reads `Running` once its control socket takes a connection, not once qemu answers a status on it (#325, decision A; stormcos#804 fix 17). The kubelet connects and closes, so the wait no longer includes qemu's QMP greeting, which comes from its main loop ~20 ms after the bind: on 12.74-era pve installs a later VM's `control` was 33 ms at p50, of which the bind was 12. A client acting on `Running` (a snapshot, a verb) still finds the socket, as #303 needed, and queues on the greeting. The hypervisor's exit and the 10 s bound end the wait as before; `ControlNotReady` now says the socket "took no connection". `control/answer=` is gone from `storm.io/start-timing`: nothing after the connect is waited.

## 2026-11-19

- **feat:** Each node service's mirror pod is in its own project (#418, stormcos#1020). `--mirror-namespaces` (`MIRROR_NAMESPACES`, default `/etc/kubernetes/mirror-namespaces.json`, which stormcos ships) maps a PID 1 asset to its namespace (`{"stormblock": "storm-block", …}`). An asset the map does not name, or no file, keeps `kube-system`. The map is read again when it changes. A mirror is created only once its Namespace exists. One left in another namespace is deleted once its new one exists. Its events, stormd's events and `containerLogs` go with it. So do the service's system claims: a mirror's `persistentVolumeClaim` resolves only in its own namespace (#372). Each claim is made in the service's namespace, its PV's `claimRef` follows, and the old claim is deleted on the pass after. The mirror and claim watches are cluster-wide. medium's `node-volumes-pairs` reads claims in every namespace, and the new `node-services-namespaces` checks that each service is mirrored once, with its claims beside it.
- **test:** medium's multi-container cases (#374): `pod-multi-exec` also execs into the sidecar, and a failed `pod-multi-stop-order` names every file the reader read and the pod's PreStop/Killing events. Run b5770e2238 (pvetest3, 12.96) saw a's preStop file but not the sidecar's, with nothing to say why.
- **test:** the `golden` suite's `golden-no-agent-fails` (#399) shuts both ways a copy is de-identified: besides masking qemu-guest-agent, its guest masks systemd-debug-generator (which installs `stormvm-seal.service` from SMBIOS credentials) and the unit. Since b515348 an agentless fedora-44 copy seals itself by the unit, so run 7ffb659a57 (pvetest3, 12.96) saw it end `Sealed` under the run's golden name, and `golden-sealed` was then refused that name. README and `vm_golden`'s docs now say a guest with the unit but no agent seals.
- **docs:** #416 verified on a node: medium b5770e2238 on pvetest3 (12.96, rustkube-node 6682813) passed `pod-logs-follow-ends` — a Succeeded pod's followed log ended in 47 ms, a running pod's 5.5 s after it exited, both with their log.
- **test:** medium's `pod-logs-follow-ends` (#416): a Succeeded pod's `log?follow=true` must end within 20 s with its log, and a running pod's followed log must end within 20 s of its exit. sc's `logs-follow-ends` covered this only from sc's suite, which this project's session cannot start; the kubelet's own suite now checks it.
- **fix:** A grown filesystem claim is grown on the node (#379). The kubelet opened the claim's mount at `/run/stormpump/pvc/<dev>`, but its `/run` is a private bind of the node's (stormcos `mount hostrun /run`). A claim mounted after the kubelet started is, from there, the empty tmpfs directory under it. So `pvc-grow` on pvetest3 (12.96, run 2a90785356) grew the volume and stayed `FileSystemResizePending`. The claim's directory is now the first of `/proc/1/root<mount>`, `<mount>` and `/hostroot<mount>` whose device is the claim's `maj:min`; none is an error that names each. The mount is also found by `maj:min`. The same lookup serves the `fsGroup` walk (#171), which was changing the tmpfs directory instead of the claim. The `pvc` suite's `pvc-grow` failure lists the claim's events.
- **fix:** A followed log (`kubectl logs -f`, `oc logs -f`, `oc debug -- CMD`) ends when the container's run does (#416). It ended only when the pod left the node, so following a Completed pod (sc's `logs-follow-ends` on pvetest1, 12.95) printed its log and then held open. Once nothing new is in the file, the kubelet asks whether the run ended: the pod finished, the container terminated for good, an init container is done, the runtime says it exited or is gone, or a restart began a newer `<restart>.log`. If so, the rest is sent and the stream closes.
- **fix:** stormvm → ac884c7 (#415, stormvm#134): cloud-hypervisor's argv states `image_type=raw` on every `--disk`, and a hot-added disk sends `"image_type": "Raw"`. Without it cloud-hypervisor v53 guessed a blank data disk raw and refused sector-0 writes, so `mkfs` on an emptyDisk failed with EIO (buildbox2#52). A rev-only bump; no kubelet code changes.
- **chore:** No stubs (#410, #411, stormcentral#1455): `deploy/check-stubs.sh`, stormcentral's nightly sweep, now runs in `cargo test` (`cmd/kubelet/tests/no_stubs.rs`), so a stub marker fails the build. The four lines it found in the vendored CRI `api.proto` are upstream's own comment on `label_selector` (a `map<string,string>`, which has no MatchExpressions to carry); they are marked as quotes (`stub-sweep: allow`), as is retry's test of an HTTP `501` status.
- **test:** the `pvc` suite's `pvc-tier-fast` (#400): a claim of `stormblock-fast` (stormcos#1039) binds, a pod writes and reads it, and its `ProvisioningSucceeded` event says `its writes on tier fast`. A skip where the class is not; runs even where #379's classes are missing.
- **feat:** A filesystem claim's StorageClass `tier` is sent on the clone of its blank (#400, stormblock#377): stormblock v24.30.0 puts the clone's own writes on that tier, while what it shares with the blank stays where the blank is. The `TierNotApplied` Warning is gone; the claim's `ProvisioningSucceeded` names the tier (`, its writes on tier fast`). `tier` takes `fast`, the blade's SSD beside its system HDD (stormblock#672, stormcos#1039's `stormblock-fast`). An engine before v24.30.0 ignores the field.
- **feat:** The kubelet reaches sbregistry under the node rule (#167, stormblock-registry#55). `--registry-ca` (`REGISTRY_CA_FILE`) is the CA an `https://` `--registry` is verified against, and nothing else is. Like `--stormblock-ca` (#312), it is read at each new connection, and an `https://` registry with no CA stops the kubelet at start. Every request (golden records, `/v1/clones`, deleting a stray clone) carries the engine's token as `Bearer`, which the registry takes as admin. It is read at each request, so a token minted or rotated after start is used. It goes over TLS, or in clear only to this host (`127.0.0.1`, `::1`, `localhost`). Nothing changes until stormcos runs the kubelet with `--registry https://127.0.0.1:5100 --registry-ca /data/stormcert/ca.crt` (stormcos#355).

## 2026-11-18

- **fix:** Containers' roots (`ctr-*`, #104) no longer count against the room for claims (#379). Each was charged its golden's full size, as if it were a claim. On pvetest1 and pvetest2 (12.95) the node's own pods then committed 60909Mi and 128202Mi of a 61362Mi data slab, with over 53 GiB free. So `pvc` runs ae59cdb016 and 822829e52d could not place even a 64Mi claim (`0 is left for claims`). A root is ephemeral, as upstream's writable layer is; what it writes is still bounded by the slabs' free space. A refusal now names the five volumes that commit the most (`; largest: …`), so the claim's events say what fills the node.
- **fix:** A golden made from a VM is de-identified from PID 1, so an SELinux-enforcing guest (Fedora) can be sealed (#399, stormvm#135; run 7d1775d365 failed it). The sealer's firmware hands the copy `stormvm-seal.service` through SMBIOS type 11 credentials. The kubelet waits until the agent answers or the unit speaks on the serial log (markers keyed by the copy's volume id, since the log is appended to). It then gives the unit 90 s to start and 300 s to finish, and takes its exit and output. The guest powers itself off. Only a guest whose unit stays silent (systemd < 256, or none) is de-identified through qemu-ga, as before, and that failure now names the agent's SELinux domain and mode (`id -Z; getenforce`).
- **chore:** stormvm → 2a60a3c (#399, also #394): `golden::SealLog`, `seal_oem_strings`, `firmware.oem_strings` rendered by both VMMs. A rev-only bump in the lock.
- **docs:** The golden-from-VM sealer's live run 7d1775d365 (pvetest1, 12.94) reached the de-identify step: the guest's SELinux denied it (qemu-ga's `guest-exec` runs confined as `virt_qemu_ga_t`), so a Fedora golden's request ends `Failed`. Filed as stormvm#135; status.md lists it as a limitation (#344). `vmi-status-volumes` passed in the same run (#373).
- **test:** RDMA verbs seen live (#348): medium on server8 (X9 blade, ConnectX-3; release 12.94) ran `pod-rdma` and passed it (run 0c4dfc15fb): the Node advertises `rdma.storm.io/hca`, the asking pod sees `rdma_cm` and `uverbs0` with `CAP_IPC_LOCK`, and the plain pod sees neither.
- **feat:** Live migration takes up post-copy when it is allowed (#397, stormvm#132). The target resolves the migration's configuration as upstream does: the `KubeVirt` CR's `migrations`, then the best-matching `MigrationPolicy`. It records it as `migrationState.migrationConfiguration`, and both ends set `postcopy-ram` from it. The source switches with `migrate-start-postcopy` when pre-copy sets no new low for ten polls, or passes `completionTimeoutPerGiB` × the guest's GiB. It records `mode: PostCopy` and an Event `PostCopy`, and refuses an abort from then on. `postcopy-paused` fails the migration. Without either object (stormcos serves neither yet) nothing changes: no post-copy.
- **chore:** stormvm → 1632135 (#397): post-copy migration (`Tuning.post_copy`, `Convergence`, `start_post_copy`). A rev-only bump in the lock.
- **fix:** An exec (lifecycle hooks, exec probes, `kubectl exec`) finds its command as the container's create did (#393, 12.93 tombstoned: cilium-agent's postStart `bash`: `executable file not found in $PATH`). Create resolves argv[0] in the image where it read it (a pallet's own path), and exec looked only in the container's root mount. Exec now tries create's root, then the container's root, then that root through PID 1's, with the image's PATH. The lookup follows the image's symlinks inside the image (`/bin -> /usr/bin`, `sh -> /bin/bash`), never onto the node's filesystem. A miss names the PATH and every root tried.
- **test:** The multi-container pod's postStart hook calls `rkn-test` by bare name, which the test image reaches only through its own `ENV PATH` (`/opt/rkn/bin`), so `pod-multi-exec` fails if hooks ignore the image's PATH (#393).
- **test:** The `golden` suite reads its source VMI's `status.volumes[]` (`vmi-status-volumes`, #373): a root entry with role `root`, its golden, its engine volume and `owned`. #373's `shipped` proof could not hold: it needs a VMI on the node at check time, and its regex `"volumes":[{"name"` assumed key order (serde_json sorts keys, so a golden disk's entry starts with `golden`).
- **fix:** A golden-from-VM request removes its failed copy through `/v1` (the record and the volume), and a restore that answers a `/v1` record with no volume of its name (one an earlier attempt left after its copy was deleted through `/api/v1`) deletes that record and restores once more (#344). Runs 2b38113e35 (pvetest2) and 7cb87fb2e3 (pvetest1): the no-agent request failed correctly, but its cleanup left the `/v1` record of `rkn-golden-<run>`, and the good request of the same name was handed it back, empty: `the engine made vol-… but lists no volume named rkn-golden-…`. A claim restored from a VolumeSnapshot (#379) does the same. The engine side is stormblock#668.
- **chore:** stormvm → f11ac55 (#390, stormvm#37). A memory snapshot opens its state device through qemu's root (`/proc/<qemu pid>/root/dev/ublkbN`) when the kubelet's `/dev` lacks the node: nightly medium runs f1622efa04 and f3f506c60c failed `memsnap-take` with `opening /dev/ublkb93 for the state: No such file or directory`. A rev-only bump; the NIC fields stormvm dropped (`vlan`, `rate_mbytes`, fd97183) are not used here.
- **fix:** A clone refused because its template vanished after it was listed (`404 fstemplate … not found`; stormblock#663 deletes a template that is not whole instead of keeping it `broken`) mints the template at once, with a `Provisioning` event saying so, and the claim clones the new one when the mint wakes it (#383). It used to be a `ProvisioningFailed` with the engine's words, and the mint waited for the claim's next pass.
- **feat:** Claims of the default class grow online (#379). Raising a Bound `stormblock` claim's request grows its volume through the engine (stormblock#655's `spec.sizeBytes`), then the PV's capacity, then, once a pod mounts it here, its ext4 or XFS online. Each step writes upstream's status (`Resizing`, `FileSystemResizePending`, `allocatedResources`, `allocatedResourceStatuses`) and events (`Resizing`, `FileSystemResizeRequired`, `FileSystemResizeSuccessful`, `VolumeResizeSuccessful` for Block, `VolumeResizeFailed` with the engine's words, then `ControllerResizeInfeasible`). A claim's bind records the engine's size, not its class's, and leaves a claim mid-resize alone. Needs the class's `allowVolumeExpansion: true` (stormcos#1032).
- **feat:** VolumeSnapshots of the default class (#379). The node that holds a claim's volume plays the csi-snapshotter for `stormblock.storm.io`: a `VolumeSnapshotContent` becomes a one-volume stormblock group snapshot, and its status gets `snapshotHandle`, `creationTime`, `restoreSize` and `readyToUse`. A refusal is `status.error`. Deletion follows the snapshot-controller and `deletionPolicy`. A claim whose `dataSource` is a `VolumeSnapshot` is restored from it (at the snapshot's size, then grown to its request); a request below `restoreSize` is refused. Needs a `VolumeSnapshotClass` (stormcos#1032).
- **feat:** A built-in PV names its engine volume id: `csi.volumeAttributes["storm.io/volume-id"]` (#379, stormblock#649).
- **build:** The workspace's `rust-version` is 1.83, not 1.75 (#384): the CNI invoker's `ErrorKind::ExecutableFileBusy` (stable since 1.83) failed `cargo clippy --all-targets -- -D warnings` with `incompatible_msrv`. The declared minimum now matches what the code uses.
- **fix:** A filesystem template the engine lists as `broken` is deleted and minted again, not waited on forever (#383, server8 12.92's warm claim probes on `pvc-ext4j-64m`). `clone_blank` took every state but `ready` as "still formatting", and #140's rebuild ran only on a clone refusal, which a listed-broken template never reaches. Now the engine's reason goes in the claim's `ProvisioningFailed` event (`template pvc-ext4j-64m is broken (<reason>); deleted; minted again`), the mint's completion wakes the claim and it clones the new one. Only `awaiting_format`, `formatting`, `sealing` and `awaiting_seed` wait; a state the kubelet does not know is a `ProvisioningFailed` naming it.
- **fix:** A VirtualMachineRestore is acted on when it is created (#381, stormvm#127). The VM maintenance loop watched snapshots, goldens, VMs and VMIs, but not restores, so a new restore waited for an unrelated event or the orphan sweep's requeue: `snapshot-restore` took 2 s on one medium run and 33 s and 35 s on two others. The loop's watches are now one list (`VM_MAINTENANCE_WATCHES`) with restores in it, and a unit test holds it.
- **feat:** VM backups off the node (#380, stormvm#31, the owner's decision A). A VirtualMachineSnapshot with `storm.io/backup-to: <store>` is shipped, once `Succeeded`, to the store by stormvm's `Transfer`, incrementally against the last backup's group still on the node. The copy is kept in `status["storm.io/backup-transfer"]` and stepped once per pass; `status["storm.io/backup"]` reports it. `waitingEngine` is retried, never failed. Once a backup is done, older backups' node groups are released, the store is pruned to the VM's `storm.io/backup-keep` (scheduled snapshots whose points went are deleted), and it is marked settled. VMs running here with `storm.io/backup-every` get scheduled snapshots; a bad annotation is an Event on the VM. A restore of a snapshot whose group left the node copies its point back from the store. New flag `--backup-store name=url@node[,token=<file>]` (`BACKUP_STORES`); the console's `GET …/backups` lists the stores' points.
- **chore:** stormvm → a302b3e (#380): the backup Transfer, spec and console route (47fb0d3). A rev-only bump.
- **feat:** A machine names its volumes (#373, stormvm#129). The VMI's status, and its VirtualMachine's (written only when it changes), carry `volumes[]` from `stormvm_spec::volumes::status`: each disk's `name`, `role`, `volumeID`, `golden`, `source` and `owned`. A hot-added disk is there on the next status write.
- **feat:** A restore's volumes have an owner as soon as they are made (#373): a `/v1` volume from a snapshot takes none. A restored disk is owned by its PVC, not the VirtualMachine: it is a claim (`owned: false`), and a VM owner would let the orphan sweep delete it under its claim once the VM was deleted. The restored memory state is owned by the VirtualMachine (none with `storm.io/retain-disks`). A refused owner holds the restore for its next pass.
- **chore:** stormvm → d952a0c (#373, stormvm#129). A rev-only bump; no manifest change, and the kubelet calls none of the changed `stormvm_block` signatures. Not main: main's backups route waits on #380.
- **fix:** A pod's `containerStatuses` are listed by container name, as upstream's kubelet lists them (#374). They came in the order of a HashMap: medium's multi-container pod on pvetest2 (run 5f536439dd) listed `b` before `a`, and the order could change from one write to the next.
- **test:** A multi-container pod in medium (#374), `pod-multi-*`. It has an init container, a sidecar and two app containers sharing an emptyDir, a claim, the network and IPC, with per-container probes, resources and hooks. The cases check: all ready; `b` reached `a` and the sidecar on 127.0.0.1; per-container logs; `exec -c` through the apiserver's `pods/exec` WebSocket (a new exec client); `/dev/shm` shared; one container restarted alone; preStop hooks ran and the sidecar stopped last. The workload `member` is new.
- **feat:** Lifecycle hooks (#374): `postStart` and `preStop` (`exec`, `httpGet`, `tcpSocket`, `sleep`) were not run at all. `postStart` runs once a container has started (an init container, a sidecar, an app container, and a restart), bounded by 2 min; a failure is a `FailedPostStartHook` event and the container is killed (its restart policy decides what next). `preStop` runs before the stop's SIGTERM, inside the pod's grace, and what it took comes off the grace left; a failure or a hook past the grace is a `FailedPreStopHook` event and the stop goes on. Sidecars' preStop runs after every app container has stopped.
- **fix:** clippy `never_loop` in the init-container wait (#375): its `loop` always ran once (each pass `break`s or returns), so it is a plain read. The behaviour is unchanged.
- **fix:** A pulled container's root keeps its owner (#372). The kubelet sent the owner to `PUT /api/v1/volumes/{id}/owner` as a bare object. stormblock reads `{"owner": …}`, so it took the owner as null and cleared it: every `ctr-ct-*` root on forge1 read `owner: unclaimed`. The body is now `{"owner": …}`, and a refusal is a warning, not a debug line. The owner also names the container.
- **feat:** Traceability for pods (#372). A built-in claim's volume is owned by its PVC (`PersistentVolumeClaim`, namespace, name, uid). This is written off the start path, and not written again once the engine says so. Pods carry `storm.io/image-digest.<c>` and `storm.io/volume.<name>` (the engine id behind each claim, or another driver's volume handle). A node service's mirror pod declares, from the engine's listing, its root clone (`root`, a hostPath of its mount) and its `<svc>-data`/`-state`/`-logs` node claims as `spec.volumes`, with `volumeMounts` and `storm.io/instance.<svc>`, `storm.io/golden.<svc>` and `storm.io/volume.<name>`. An existing mirror pod is patched when these differ, or made again if the apiserver will not patch its spec, and an engine volume change starts a mirror pass. `/stats/summary` gives each pod a `volume[]` with the same `volumeId`, `pvcRef` and the engine's sizes.

## 2026-11-15

- **docs:** The long suite runs a whole night and catches a real kubelet stall (#61, closed). ccfea13ac4 (165093b, pvetest1, 12.81): 632 pass, 2 fail. wave-40's slowest pods took 31-32 s by their own timestamps, while the runner's slowest API call took 39 ms. The 2026-11-14 entry's cause, the runner's 30 s client timeout, was wrong: the kubelet held a step of pods for ~30 s. Filed as #370.

## 2026-11-14

- **fix:** A golden-from-VM request knows its copy by the engine's id (#344). stormblock's `/v1` restore (`volume_from_snapshot`) answers the `/v1` contract's id (`vol-<hex>`), and the kubelet handed it to `/api/v1` calls, which take the engine's uuid. Run 9f184d6390 on pvetest2: the sealer's attach was a 404, and the cleanup's delete of that id was a 404 too, which counts as done, so the copy stayed under the golden's name and the next request was refused "already on this node's engine". After the restore, the copy's id is now looked up by name. If the engine lists no volume of that name, the request is `Failed` and says the copy was not removed. `golden-no-agent-fails` now passes only when the request failed for its missing agent, not for an earlier step.

- **fix(test):** long measures a pod's start from the pod as well as the runner (#61). Both night runs at 7406719 went the whole window (7dae7cfca6 on pvetest1: 664 pass, 1 fail; 0e99f2d197 on pvetest2, flowsdn: 658 pass, 1 fail). Each failed one wave on a p95 start of ~31 s while every other wave's p95 stayed under 4.6 s. ~30 s is the runner's own client timeout, and the poll dropped a failed list, so one hung API call blinded the runner for 30 s and every pod of that step read 30 s late. A pod's start is now the lesser of what the runner saw and its own `startedAt - creationTimestamp` + 1 s (both are second-resolution timestamps, so it is still an upper bound). Each wave records `api_slowest_ms` and `api_errors`, names a call over 5 s, and a slow wave names its three slowest pods with both times.

## 2026-11-13

- **fix(test):** `golden`'s requests carry `spec.image` (#344). The `VirtualMachineGolden` CRD (vmimages 06bcff6) requires it, and run d74a5827f5 on pvetest2 (12.81-flowsdn) had both requests refused `422 spec.image: Required value`. The kubelet does not read it; the suite names the golden itself, a CloudImage that does not exist, so vmimages leaves the request alone.

- **fix:** stormvm → c9cd494 (#367, stormvm#37): a memory snapshot's state is saved through `fd:`, not `file:`. qemu opened a `file:` target with `O_TRUNC` and `ftruncate`d it, and the state volume is a ublk block device, so every `memsnap-take` failed with `failed to truncate migration file to offset 0: Invalid argument`. stormvm now opens the device write-only without truncating it (in the kubelet's process), passes it with `getfd` and fsyncs it once qemu says `completed`. It also brings usb-tablet on qemu-xhci for framebuffer VMs (stormvm#76). A rev-only bump: no manifest or API change, and the kubelet still calls `take_with_memory`.

- **test:** A `golden` suite (#344, on request, `requires = ["kvm"]`, 30 min): two VMIs from the release's Fedora golden on this node (one prints its `/etc/machine-id` on its console, one masks its qemu-guest-agent), then `VirtualMachineGolden` requests for one run-named golden: the agentless one must end `Failed` with nothing left behind, the other `Sealed` with volumeId and sha256 (the name being free again proves the failed attempt removed its copy), and a VMI booted from the golden must print a different machine-id. Consoles are read through the `subresources.kubevirt.io` console door (a minimal WebSocket reader in `test/src/api.rs`). The sealed golden stays on the node's engine (a test's storage user may not delete it); `cleanup` names it as a skip.

- **fix(test):** long's waves stop at a memory floor (#61). Its second night run (ef37856d6b, pvetest3) lost the node's apiserver as the first wave started: 80% of 110 slots is ~88 BestEffort pods, and pve shows the VM at a 15.9G memory peak (idle 9.6-12.4G) with no power cycle. A wave now goes in steps of ten, each waited on, and stops adding pods when the node's `MemAvailable` (the runner's `/proc/meminfo`, used only when its `MemTotal` is the Node's `capacity.memory`) is under 20% of `MemTotal`, at least 1 GiB (`RUSTKUBE_NODE_TEST_MEM_FLOOR_PCT`). Later waves take the first wave's size. Each wave's fields carry `mem_before_mib`, `mem_low_mib` and `mem_stopped`; a wave that could add no pod fails.

- **docs:** Audit against main 0c4a931 (`git log --since=2026-11-06`): status.md gains the golden-from-VM (#344) and `/vmInstance` refusal (#342) rows and lists the open issues whose gaps the code still has (#327-#330, #334, #320, #351, #324, #336, #346, #347, and others) under "Promises the current code does not fulfill"; CLAUDE.md's baseline and open list, api.md's audit date. No code change.

## 2026-11-12

- **fix:** Pod conditions carry `lastTransitionTime` (#340). The kubelet wrote PodScheduled, Initialized, ContainersReady and Ready with no transition time, and overwrote the scheduler's, so a reader of the pod (the cluster test's "pod's own timestamps", stormcentral#1274) saw "scheduled not set, Ready not set". Each condition now keeps its time from the last status while its value holds, and takes the write's time when it flips or is new. PodScheduled takes the bind's (`storm.io/scheduled-at`, else creation). An unchanged status still compares equal to the last one, so it is still not written again.

- **perf:** A projected volume's sources are fetched at once, not one after another (#340). On a worker, kube-api-access's TokenRequest and its kube-root-ca.crt ConfigMap each cross to the apiserver; in a row they were 328 ms of a worker's first pod (5 ms on one node).

## 2026-11-10

- **fix:** stormvm → 13a0781 (#355, stormvm#7). A `pod:passt` VMI's passt now starts on a node. It runs `--runas 65534:65534` by number, because a stormcos node has no passwd entry for `nobody`, so passt exited before binding its socket and every start was refused at `HelperReady`. Its socket moves to `<socket_dir>/passt/<tap>.sock`, a directory owned by 65534 with mode 0700. Rev-only bump: no API the kubelet uses changed, and no kubelet code names the socket path.

- **feat:** RDMA verbs for a pod that asks (#348, stormcos#914).
  - **Node:** with the stormpump engine, a node advertises `rdma.storm.io/hca: <n>` in capacity and allocatable, one unit per `/sys/class/infiniband_verbs/uverbsN`. It is advertised only while `/sys/class/misc/rdma_cm` is there, and read on each heartbeat, with no device plugin.
  - **Container:** one that asks for it in `resources` gets the node's `/dev/infiniband/{uverbsN,rdma_cm}` bound at the same paths, plus `CAP_IPC_LOCK`, so it can register memory regions past `RLIMIT_MEMLOCK`. One that doesn't ask gets neither.
  - **No devices:** a create on a node without them is refused, naming what is missing, and retried.
  - **Follow-ups:** a real `RLIMIT_MEMLOCK` waits on stormpump#230 (no rlimit in its spec). Placement by extended resources is rustkube#315.
  - **Test:** medium's `pod-rdma` (workload `rdma-view`) checks it where a node advertises the resource, and is skipped elsewhere.
  - Not run on a node: no test machine has RoCE verbs loaded yet (stormcos#914).

- **test:** A `metadata` suite (#342, run on request, `host_network`). A host-network pod asks its node's kubelet `GET /vmInstance/<address>` with its own bound ServiceAccount token, as stormimds forwards it, at 127.0.0.1 and at the node's InternalIP, and expects its own Pod metadata. With no workload token it expects 404. A refusal reports the kubelet's `error` (6f94966), so the run names which check stormimds#19's 404 met, without waiting on a stormimds run. New workload mode `vm-instance`. Result: on 12.74 (rustkube-node 78bf751) all three answered `404 no machine at <ip>`, because `ip -o addr show` matched none of the node's addresses, not even 127.0.0.1. That was #342's cause. On 12.78, which has 6f94966's getifaddrs, the suite passes 3/0/0 (run ccb750ba4b).

- **feat:** stormvm → 71bf5b5 (#352, stormvm#117). A VMI's `spec.domain.machine.type` is honoured instead of refused: `q35` (the default), `pc`, `pc-q35-X.Y` or `pc-i440fx-X.Y`. A `pc` (i440fx) machine takes `ide` disks (up to four), for guests such as ReactOS. stormvm refuses `ide` on q35, `sata`, secure boot or `pcie` passthrough on `pc`, and `pc` on cloud-hypervisor. Hot-adding a NIC or virtio disk to a `pc` VM is refused, naming its missing PCIe hot-plug ports; an `ide` disk is start-only, like `sata` (`vm_hotplug`'s existing refusal). Rev-only bump: no API the kubelet uses changed.

- **test:** The two #332 medium cases match what a real node says (medium 3d67200f62 pvetest2, 2510dd9b19 pvetest3, 12.74: both failed only on their own checks). `pod-carried-image` read `storm.io/instance.main` as the root's `ctr-…` name; it is the engine volume id, so the case now needs a root that is not the listed volume itself. `pod-image-on-no-list` wanted a 404; with forge as a peer the kubelet's cluster demand (#79) gets the registry's 503 "not on this node … no peer has it", which is the same "no such image" and is now accepted. Both pass on pvetest3 (3de88a5e17).

- **fix:** stormvm → 893b2e8 (#345, stormvm#28). A VM snapshot restore now asks stormblock for no slave replicas: before, every restore on a single node was refused `507 out_of_space: need 1 distinct node(s) for slave replicas, found 0`. A memory snapshot's state volume is created with stormblock's size units (`512M`, not `512Mi`), which it refused. The same restore call makes #344's golden copy. Rev-only bump: no API changed.

- **feat:** The kubelet makes a golden from a running VM (#344, vmcloud-image-operator#50, stormvm#17). It reconciles `VirtualMachineGolden` (`storm.io/v1alpha1`) requests whose `spec.vm` runs on this node.
  - Steps: the root disk snapshotted alone, a copy made under `spec.golden`, the copy booted as stormvm's sealer (no NIC, no seed, agent on), de-identified through the agent (its end marker checked), powered off and detached, sealed, the group snapshot deleted.
  - Status: `Snapshotting`, `Sealing` (with `volumeId`), then `Sealed` with `node`, `volumeId`, `volume`, `sha256`, `arch`, `firmware`, `provenance` and `sealedAt`, or `Failed` with the reason. On a failure the sealer, the copy and the group are removed.
  - A guest with no agent fails. A volume already named `spec.golden` is refused before anything is made. A request runs once; one interrupted by a kubelet restart is failed and cleaned up.
  - The golden has no owner: it outlives its VM, and #75's sweep would delete a VM-owned volume once the VM goes.
  - The sealer is launched through the kubelet's own VM start (the deposit window) under uid `vmgolden-<request uid>`; the orphan and adoption passes leave it alone.
  - Not run on a node yet. On one node it needs #345's stormvm (a restore with no slave replicas).

## 2026-11-07

- **fix:** `/vmInstance` says why it refuses a host-network pod's token (#342, seen by stormimds#19 on pvetest2). Before, five checks failed silently into the same `404 no machine at …`.
  - The 404's `error` and a WARN line now name the check: the TokenReview unanswered or refused, the token not authenticated (with the apiserver's words), not bound to a pod, bound to a pod on another node, or the pod unreadable, recreated, placed elsewhere or ending.
  - A token presented for an address that isn't the node's is logged with the node's addresses.
  - The node's addresses come from getifaddrs(3), not `ip -o addr show`. An `ip` that ran and failed printed nothing, so every address read as "not the node's", and a host-network pod went to the machine index.
  - Not run on a node yet: the next `stormimds node` run says which check it was.

- **docs:** #340's "first pod on a cluster worker" is mostly a measurement artifact. The cluster test polls every 2 s, so its pod steps read 2.0, 2.1 or 4.1 s. The worker kubelet's own start timing in the same runs is 0.2 s on flowsdn; on cilium the slow part is the CNI (stormcos-cilium#51). Filed stormcentral#1274 for pod timing from the pod's own timestamps, with the kubelet's phases. No kubelet change.

- **feat:** A bound built-in claim can move to another node under the same PVC (#338, stormcos#806 tests 1 and 5). Ask with `storm.io/move-to: <node>` (optionally `storm.io/move-set: <RAID set>`) on the PVC.
  - The kubelet holding the claim mirrors its volume there with stormstorage's migrate and reports `storm.io/move-state` `copying`, then `synced`. At `synced`, stormcluster's drain evicts the pod.
  - Once no pod here runs on the claim: `cutting-over`. The kubelet detaches the volume, cuts over, retires the source, and points the PV's `nodeAffinity` and `storm.io/node` at the target. Then `complete`.
  - Progress is in `storm.io/move-progress`; failures and refusals in `storm.io/move-reason`, with Events. These are the names stormcluster#104 and stormcos_qa#84 read.
  - Refused: RWX/ROX claims, a claim pods on another node use, node-service volumes, and a target that doesn't exist, isn't Ready, or has no room.
  - A failed copy, a refused cutover, or a request taken off before the cutover leaves the claim where it was.
  - A pod on the old node now waits on a claim being cut over, or whose PV names another node. Before, it got a fresh, empty volume beside the moved one.
  - The pod manager takes `--stormstorage`.
  - Not run on two nodes yet.

- **feat:** A stopped VM's disks move to another node, and it starts there (#339, stormcos#806 test 3). Ask with `storm.io/move-to: <node>` on the VirtualMachine. The kubelet whose engine holds the VM's own disks (golden clones, emptyDisks) mirrors each one with stormstorage's migrate, then cuts over once it is in sync (nothing is attached, so no pause) and retires the source. The record is #302's `storm.io/disk-moves`, written on the VM's template so the next VMI carries it and its start attaches the moved volumes. Once every disk is there, the template's `nodeSelector` names the node, so the scheduler places the next VMI on it. Progress is in `storm.io/move-status` on the VM, with Events.
  - Refused while a VMI exists, and said on the VM.
  - A VMI that appears mid-copy aborts the copy.
  - A failed disk aborts the others still copying.
  - A start waits while a move is in flight, or while the disks are on two nodes.
  - A start on a moved volume sets the VM as its owner in that engine.
  - Not run on two nodes yet.

- **chore:** stormvm 0225218 → 6e188a6 (#337, stormvm#1). A cloud-hypervisor VMI that doesn't mention the guest agent no longer gets one by default; before, it was refused at render ("it has no virtio-serial; use vsock"). A VMI that asks for the agent by name is still refused, and says why. No kubelet code change: `VmSpec` and `from_kube` are unchanged. stormvm-block gains `rustls` in the lock, already in the graph at 0.23. Its new `with_ca` is not used here yet: that is #318.
- **fix:** A VM start the engine refuses says why (#335, stormvm#7). The VMI read `stormpump refused: Failed { op: 18, errno: 10, step: 9 }`; it now reads the op, errno and step in words, says when a helper exited before it was ready (ECHILD at the helper's step), and quotes the last lines `hypervisor.log` gained in that attempt, where the helper (passt) prints its reason. Only this attempt's lines: a retry never quotes the previous one's.
- **test:** Two new medium cases for carried images (#332, #294, stormcos#826). `pod-carried-image` runs `nextnfs --help` from a golden the release lists in `/etc/stormblock/carried` and doesn't mount at boot, and checks it Succeeds on its own `ctr-…` root. It skips, saying why, on a release that doesn't show that. `pod-image-on-no-list` checks a bare image on neither list gets the registry's 404.
- **docs:** The PVC size test passes on real disks (#64): medium e129544315 (a1ea812, C2NR0Q2, 12.64) passed 34 with 1 skip by design, with real claims in every class from 1Mi to 1Ti, arbitrary sizes, raw block at `/dev/xvda`, and refusals above the node's maximum and above the ladder. Classes from 4Ti to 1Pi have only been refused, because no test machine has that room.
- **docs:** External CSI drivers verified on a node (#52): `csi` 876bbe55ab (ea2692a, pvetest1, 12.64) passed 5 with 1 skip, covering registration, a pod writing through NodePublish, NodeUnpublish on delete, a new pod reading the data back, and deregistration. Not covered on a node: NodeStage, `attachRequired: true`, a third-party driver, and a kubelet restart (#334).

## 2026-11-06

- **test:** `csi-kubelet-restart` is skipped until a restarted kubelet adopts its pods (#52, #334). Each new kubelet starts every pod again, including the suite's runner and its restart pod, which signals the new kubelet, so the case looped the node's kubelet: 9 starts in 2 minutes on pvetest2. That rerun of the runner also explains the 409s on the suite's own objects, and probably the control plane lost on 2026-11-06.
- **docs:** The medium suite passes on a node for the first time (#61): d80cfd8e8c, pvetest2, 12.64-flowsdn, 34 pass, 0 fail, 1 skip by design. A raw block claim at `/dev/xvda` now gets the device, exactly 1048576 bytes (stormpump#222, 12.64 on). The README and status no longer say it doesn't work. The long suite has not run yet.
- **feat:** `VMI … started:` and `storm.io/start-timing` gain `control/answer=` (#325): the part of `control` after the hypervisor's socket took a connection. On 12.63 and 12.64 the flat ~102 ms is gone, but `control` is still 29-43 ms on a warm pve VM and 132-391 ms for the first VM of a pass, above the 20 ms target. Polling is at most 5 ms of that, and this line says whether the rest is qemu's bind or its answer. The `report` step is back to 3.1-12 ms warm on pve, with one 154 ms of 12.
- **docs:** The PVC size cases passed live for the first time (#64, medium 5d70bf4679, pvetest2): classes 1Mi to 16Gi and the arbitrary sizes below that. Classes above 16Gi and the 1Ti mint have not run: pvetest2's maximum is 16Gi, and hardware runs wait on the owner's answer.
- **docs:** The `csi` suite's first runs on a node gave no result (#52): 562ae87cdb stopped at a 409 on its own CSIDriver, and pvetest2's control plane went down during 045726d654 and stayed down. Cause not known yet; the suite is not run on another machine until pvetest2's console has been read.
- **test:** Medium's first real run (ce5d01a254, pvetest2, 12.63-flowsdn: 31 pass, 2 fail, 1 skip) led to two suite changes (#61). `pvc-size-above-ladder` now places its pod with `spec.nodeName`, because the scheduler refused it on capacity before the kubelet's own check was reached. A size case now reports the pod's log, because the status has no termination message (#162) and a failed case said nothing. New case `pvc-size-block-1mi-outside-dev`: a 1Mi raw block claim with its device at `/block/xvda`, to tell the kubelet's half from stormpump's tmpfs over `/dev`. It passes (`/block/xvda` is exactly 1048576 bytes) while `/dev/xvda` is a 65536-byte file on the tmpfs: filed as stormpump#222, and README, status.md and the deck now say a `devicePath` under `/dev` does not work yet.
- **feat:** A golden the release carries runs with nothing mounted at `/pallets/<name>` (#294, stormcos#647, stormcos#820). New list `/etc/stormblock/carried`, one `<vol>:/p/<image>` per line, the grammar of `/etc/stormblock/mounts`; the initramfs does not read it, so a server moves from one file to the other with no stormblock change and saves its attach and mount on every boot.
  - A listed image reads as present and needs no registry golden, once the engine holds its sealed `<vol>.golden`. Each container's root is a clone by volume name, as every root already is, and argv[0] and user names are read from that clone. The config is still the registry's record.
  - A mount-list entry that did not mount resolves the same way.
  - A listed golden the slab does not hold goes to the registry as before. An engine that does not answer is ErrImagePull, retried.
  - A name on neither list is never looked for in the engine: the slab also holds blanks like `fastetcd-data.golden`, and other images cost no listing.
  - Not yet run on a node: no release has the list.
- **perf:** A VM start no longer waits a flat ~100 ms for the hypervisor's control socket (#325, stormcos#804). stormvm's `status_when_up` slept a fixed 100 ms after a refused connect. The kubelet now asks `Machine::status` itself: every 5 ms for the first 100 ms, then every 25 ms to 1 s, then every 100 ms. The 10 s bound and the rule that any answer counts are unchanged.
- **docs:** Refresh from code since 2026-10-30: status.md (audit header, rows for #312 engine TLS, #311 container start steps, the stormvm 0225218 pin; test runs now wait on registry 9912c98, stormcos#271 closed), CLAUDE.md's reference. README, configuration.md, api.md and metrics.md already carried #301-#304, #311, #312; checked against the code, no promise without an issue.

## 2026-11-04

- **feat:** The kubelet's engine client speaks `https://` (#312, stormblock#203, stormcos#374). New `--stormblock-ca` / `STORMBLOCK_CA_FILE`: the CA an `https://` `--stormblock` is verified against, and the only thing it is verified against (no public roots, no skip).
  - A certificate from another CA or for another name is refused in the handshake, so the token is never sent.
  - The file is read at each new connection, so a CA written after the kubelet starts, or renewed, needs no restart. A file that later goes or does not parse keeps the last good CA, logged.
  - `https://` with no CA stops the kubelet at start. `http://` works as before, with or without a CA.
  - Not yet: stormvm's own client (snapshot, restore, the console's `snapshot` verb) gets the same URL with no CA (stormvm#110, #318).

## 2026-11-03

- **feat:** `container/<name>` is taken apart in the start timing (#311): `/lookup`, `/clone`, `/attach`, `/mount`, `/define`, `/volumes`, `/spawn`, `/identity`, `/other` in `storm.io/start-timing`, the Event and the INFO line, with a `kubelet_pod_start_phase_duration_seconds{phase="container/…"}` histogram per step. What the X9 blades' 4–9 s is made of: on server7 12.58 mostly stormblock's clone (2.0–3.5 s) and stormpump's `Spawn` (0.2–1.4 s), read from the kubelet's lines; the next blade sample says it directly.

- **docs:** #310 diagnosed, no kubelet change: a slow `sandbox/cni` right after a reboot is Cilium's `endpoint-create` API rate limiter (the wait between creates equals the mean processing time of the last 10), not claims or storage. Boot-log replay on the Dell and server7 matches within 0.04 s. README's `sandbox/cni` row and status.md say so; the fix is the agent's `api-rate-limit`, asked on stormcos-cilium#38.

- **fix:** A VMI reads `Running` only once its hypervisor's control socket answers a status (#303, stormvm#28). Before, it read `Running` at the engine's spawn, before qemu bound QMP, so a snapshot 1 s later failed with `control.sock is not connectable`; every other verb and client acting on Running had the same race. The start waits for `Machine::status_when_up` for up to 10 s and stops early if the hypervisor exits. A socket still not answering after that is reported `Running` with a Warning `ControlNotReady` Event, and the machine is not stopped. The new start-timing step is `control`.

- **fix:** stormvm 01ac271 → 0225218 (#304, stormvm#103), every stormvm crate by rev; stormpump stays 9877a97. A VMI with the machine-wide `storm.io/bridge` no longer puts a multus or SR-IOV interface on that bridge: the annotation replaces only the pod network (or no network), so an unwired SR-IOV NIC is refused at start instead of the VM running with a second bridged NIC, and a multus VLAN NIC (#85) stays on its VLAN. `storm.io/bridge.<iface>` on an `sriov` binding is refused by `from_kube`. No API change (rev-only bump in pkg/kubelet/Cargo.toml and Cargo.lock).

- **feat:** A running VMI's disk moves to another node's storage while the VM stays where it is (#302, stormvm#29). The request is the VMI annotation `storm.io/move-disks` (`{"<disk>": "<node>"}`).
  - The kubelet mirrors the disk's volume through stormstorage (stormstorage#44). It records the move, with its progress, in `storm.io/disk-moves`.
  - Once the copy is in sync, the kubelet pauses the guest, cuts the migration over and attaches the copy through the node's stormblock (stormblock#328). It puts the disk on the copy's device with stormvm's `Machine::switch_disk`, runs the guest again, detaches the old volume and completes the migration.
  - The next start uses the copy.
  - A failure before the switch runs the guest on its own disk and aborts the copy. A switch that answers an error is `unknown`, and nothing is deleted.
  - A copy no longer asked for is aborted, and so is a copy whose VMI is deleted.
  - Refused: claims, handed volumes, the seed, cloud-hypervisor, and a machine being live-migrated. A machine with a moved disk is not live-migrated (#40).
  - stormvm 93cf070 → 01ac271 (rev only).
  - Filed stormblock#519: relay `PUT …/owner` to the peer, so a moved disk is deleted with its VM.
- **fix:** stormvm a8b509d → 93cf070 (#301, stormvm#28), every stormvm crate by rev; stormpump stays 9877a97. A VirtualMachineSnapshot of a VM whose guest agent channel has nobody behind it no longer fails after two 30 s waits (`guest-fsfreeze-thaw did not answer`): the agent is pinged first (≤ 5 s), a silent one is `NoGuestAgent`, crash-consistent, no freeze or thaw. A snapshot right after Running no longer fails `control.sock is not connectable`: an unbound control socket gets 5 s. No API change (upstream changed no Cargo manifest; rev-only bump in pkg/kubelet/Cargo.toml and Cargo.lock).

## 2026-10-30

- **docs:** #86's work plan: stormblock-registry#116 (v0.45.0) fetches `registry/<c>:<sha12>` into `component-<c>-<sha12>` on the contract the kubelet already uses; the live check waits on forge's registry deploy (stormcentral#542) and the nodes' forge peer (stormcos#271).
- **docs:** Refresh from code since 2026-10-23: status.md (audit header, #40 live migration, #160/#292 startup and ring, the multus suite, gap rows: #181 gone, #298 added, #160 out of the regressions row), CLAUDE.md's implementation reference. README, configuration.md and api.md already carried #40/#160/#292.

## 2026-10-29

- **feat:** Live migration of stormvm-started VMIs (#40), the node half of rustkube#184's
  `status.migrationState`. The source mirrors each of the machine's volumes to the target through stormstorage
  (stormstorage#44, `storm.io/migration-disks` on the VMI); the target (listed by
  `status.migrationState.targetNode`, never started cold) waits until every copy is synced, attaches the copies,
  starts the machine with `-incoming defer`, arms qemu's TLS listener and writes `targetNodeAddress` +
  `targetDirectMigrationNodePorts`; the source sends over TLS (stormvm#30: node certificate, verify-peer,
  multifd 4, auto-converge, 300 ms downtime), writes `startTimestamp`, then `completed`/`failed` and
  `endTimestamp`; `abortRequested` fails it before sending or cancels the transfer (`abortStatus: Succeeded`).
  After success the source's paused copy is stopped at once and never restarted there; the target adopts the
  machine and cuts over and completes each disk. After a failure the source aborts the mirrors and the target
  drops its receiver. New flags `--stormstorage`, `--stormstorage-token-file`, `--migration-tls-cert`/`-key`/`-ca`,
  `--migration-port` (49152). Not yet: cloud-hypervisor, a disk the VM does not own (claims), the pod network.

## 2026-10-28

- **docs:** #92 half 1 verified live: in vm-waves 572366a0a2 (pvetest2, 12.21), the `noCloud` accessCredentials key
  let ssh in on 6 VMs. Half 2 ("Add my keys" through the guest agent) waits on stormcos_qa#52's `agent-keys` step.

- **docs:** #91 closed on its live check: in stormcos_qa vm-waves 572366a0a2 (pvetest2, 12.21), each bridged VM
  showed its lease in `status.interfaces[].ipAddress` and accepted ssh within 12–13 s. Filed #298 for the run's
  failed-start failures.

- **fix:** After every kubelet start, each API pod (coredns, the CNI agent's, every Deployment's) waited a fixed 2 s
  before its first start attempt (#160, stormcos#300): its first pass met startup admission closed (the pod/VMI
  lists, adopted pods' specs, VM claims) and was sent back for `sync_interval`, with nothing to wake it when admission
  opened, and `pods_synced` was stored only after the list had already woken the pods. A pass that meets it closed is
  now parked (`Executor::park`), and every parked workload is woken the moment a pod or VMI list opens it
  (`wake_parked`, logged with the count); `pods_synced` is stored before the list wakes the pods. The 2 s stays as the
  fallback. Seen on pvetest2 (12.58): coredns, flowsdn and snapshot-controller `wait=2003–2144ms` on every kubelet
  start, static pods ~10 ms.

- **test:** A `multus` suite in the test container (#233's live check): a bridge and a macvlan
  NetworkAttachmentDefinition give a pod `net1`/`net2` with IPv4 addresses, inside the pod (new workload mode
  `expect-nics <hold> <ifname>…`) and in `k8s.v1.cni.cncf.io/network-status`; a missing NAD fails by name
  (FailedCreatePodSandBox); a one-address host-local NAD used by two pods in turn proves teardown DELs the
  attachment. `test/requires.toml` `[multus]` (600 s, nodes read). Needs the standard CNI plugins in cni-bin
  (stormcos#495) and the NAD CRD.

## 2026-10-14

- **feat:** A VMI's start says where its time went (#259): `storm.io/start-timing` on the VMI, a `StartTiming`
  Event and an INFO line, with `created`, `wait`, `unwind`, `lock` (the orphan sweep's disk lock), `seed`, `keys`,
  `owner`, `disks` (+ `disk/<name>`), `network`, `resume`, `window`, `launch`, `record`, `report`, `total` and
  `attempts`. Written after `Running`; the `Started` Event is now queued after the `Running` patch instead of awaited
  before it. For pvetest1's install probe, whose second VM reads `Running` 3.5–6.7 s late since 12.19 while its
  guest boots on time (the node's log shows 6.3 s inside one start attempt, untimed until now).

## 2026-10-13

- **chore:** stormvm e929b8f → a8b509d (#255; stormpump stays 9877a97, only the rev moves). Brings: a `pod:passt` NIC's
  passt as a stormpump helper on the hypervisor's spec (stormvm#7; `realise` removes a stale socket first; the binary is
  stormcos#565, without it the start fails at `HelperReady`); `Machine::add_nic` refuses a hot-added passt NIC by name,
  which #246's `HotplugSynchronized` now reports instead of qemu's connect error; cloud-hypervisor's display (stormvm#1:
  a VMI with a framebuffer and `vmm: cloud-hypervisor` gets a `stormvm display` helper, its RFB on `vnc.sock`, so
  `/vmConsole/…/vnc` serves it; `vmm: auto` still sends a framebuffer to qemu); console `admitted_by_host` (stormvm#13,
  used by #254). No kubelet code changes.

- **feat:** A running VMI's memory goes below its boot size through the balloon (#252, stormvm#19): #246's memory step
  calls `set_memory_within(bytes, floor)`, the floor the machine's registration `memory_min` (else the spec's
  `memory.min` below its size); below it is the `HotplugSynchronized` refusal. `status.memory.guestCurrent` is
  `MemorySize::current()` (balloon + hot-added), `guestRequested` what was asked; a squeeze is followed for at most
  5 min. (`Registration.memory_min` in the test literals came with #251's bump.)

- **feat:** VM snapshots with memory, and restores that resume from them (#251, stormvm#37; stormvm 7a7baf2 → e929b8f).
  `storm.io/memory: "true"` on a VirtualMachineSnapshot takes it with `take_with_memory` (state volume in the same
  group; status `storm.io/memory`, `storm.io/stateVolume`, `storm.io/memoryBytes`; refused with disks on other drivers'
  claims). Its restore also makes a volume from the state member and puts `storm.io/resume-state` on the VM's template;
  the VMI made from it starts with `-incoming file:<device>` (`plan::build_receiving`), once; a refused stream, an exit
  or no running guest within 10 min is a cold boot of the same VMI from the restored disks; the restore says
  `resumed` / `cold-boot` and why, the VMI gets `Resumed` / `ColdBoot`, the state copy is deleted.
- **feat:** A deleted VirtualMachineSnapshot takes its content with it (#251): finalizer `storm.io/snapshot` at claim
  (with an engine), the group snapshot and the state volume deleted on deletion unless `spec.deletionPolicy: Retain`.

- **feat:** A VirtualMachineSnapshot's status says its step, disks and size (#187, stormvm#45). The take goes through
  stormvm's `take_with_progress` (both the stormblock-only and the #157 VolumeSnapshot paths) and each step
  (`idling`/`freezing`/`cloning`/`thawing`) is merge-patched onto `status["storm.io/step"]` as it is entered, by one
  writer joined before the result; the result is `snapshot_status_with` its `SnapshotDetail`: the step reached (the
  failing one on `Failed`), `snapshotVolumes.includedVolumes`/`excludedVolumes`, `storm.io/sizeBytes` (stormblock's
  members; none when a VolumeSnapshot's size is unknown). README.

- **fix:** A node service's mirror pod is never run as a pod (#249, stormcos#547). It was left out only by its
  `kubernetes.io/config.source: stormpump` annotation; now any of the mirror's marks counts (that annotation,
  `storm.io/mirror`, the `storm.io/component=node-service` label, or a `stormpump://<asset>` image), for API and static
  pods, and the image service refuses a `stormpump://` image instead of resolving it by its last component to a pallet
  (`stormpump://sshd` → `/pallets/sshd`, a second sshd on the host network). No path started one before (checked: the
  LIST/watch filter, `recover_state` adopts only the engine's sandboxes); this makes it impossible, not just unused.

- **feat:** A running VMI's disks are hot-added and removed (#247, stormvm#23; stormvm e1a84f1 → 7a7baf2). On #246's
  pass, the spec's disks against the machine's: an added disk is resolved and attached as at start (golden clone,
  emptyDisk, claim; owner as at start), then `add_disk` (virtio on a free `hpN`, or `scsi-hd`; `cache.direct` and
  `discard` as at boot); a refused add detaches it (a CSI disk: only that disk, new
  `PodManager::teardown_vm_csi_disk`) and deletes what was made for it; a claim not ready is retried every 10 s. A
  removed disk: `remove_disk`, then detach (CSI: unpublish that disk); the volume is kept (#75). The registration's
  disks follow. `status.volumeStatus[]` (`Ready`, a hot one's `target` and `hotplugVolume`; `Pending` with why).
  Seeds and non-virtio/SCSI buses are start-only.

- **feat:** A running VMI's cpu, memory and interface changes reach its machine through stormvm's hotplug verbs (#246,
  stormvm#24). stormvm e1a84f1: `cpu.maxSockets` and `memory.maxGuest` are rendered as headroom (qemu `maxcpus` + a
  virtio-mem device, cloud-hypervisor `max`/`hotplug_size`), and every qemu VM gets four empty PCIe root ports
  (`hp0`…`hp3`, after every other device: no slot or guest NIC name moves). The kubelet (`vm_hotplug.rs`, from
  `reconcile_one` once per VMI generation) compares the spec with what the machine was last given, recorded beside its
  registration (`/run/stormvm/<ns>/<name>/kubelet-hotplug.json`; a machine adopted without one takes the spec as
  given): vCPU total → `set_vcpus`, `memory.guest` → `set_memory` (status read every 2 s while the guest takes it in),
  an added interface on a node bridge or a secondary NAD in the VMI's sandbox (NAD recorded, CNI ADD, tap, `add_nic`,
  watcher/DHCP, network-status), a removed one `remove_nic` then its watcher, DHCP and CNI DEL. The pod network (and a
  NAD replacing it) stay start-only. Status: `currentCPUTopology`, `memory {guestAtBoot, guestCurrent,
  guestRequested}`, `interfaces[]`; a refusal is `HotplugSynchronized` False with the verb's words and a Warning
  `HotplugRefused` Event, never a failed machine. Tap watchers and DHCP responders are keyed by MAC, not NIC index.
- **fix:** (stormvm#92, in the same bump) qemu's `-smp` takes the vCPU total once: a VMI with `cpu: {cores: 2,
  sockets: 2}` ran 8 vCPUs and now runs 4 at its next start; a total the topology does not divide is refused
  (`CoresNotDivisible`).

- **feat:** A combustion VM's seed disk is combustion's volume (#245, stormvm#63). stormvm d16a49b → def7521 (e67a34a
  delivers combustion on the seed disk and drops its `CombustionNotDelivered` refusal), and in the same change the
  kubelet writes the seed through `stormvm_cloudinit::medium`: a VMI with `storm.io/combustion` and a
  `cloudInitNoCloud` volume gets a vfat volume labelled `combustion` holding `/combustion/script`, with `keep_case`
  (stormblock#326, 62caa6e, needed on the node); any other VMI the NoCloud `CIDATA` seed as before (no `keep_case`, so
  an older engine still takes it). A VM whose provisioning reads no seed (ignition, storm) is refused before the volume
  is made. README.

- **build:** Every git dependency is pinned by `rev`, transitive ones included (#210, stormcentral#571's SBOM check).
  stormpump and stormpump-abi move from `branch = "main"` (cc878b9) to `rev = 9877a97` (stormpump main of 10-10, which
  pins stormcast 3cec734 by rev, stormpump#123); every stormvm crate moves b2f88b8 → d16a49b (stormvm main, which pins
  the same stormpump 9877a97, stormvm#82; after b2f88b8 only that pin and stormvm-verify changed). The graph is back
  to one stormpump (it had two: stormvm's f466116 beside ours), and `Cargo.lock` has no git source without `?rev=`.

- **fix:** `:10250` no longer waits on the apiserver for every request (#244). Each bearer token was sent to the
  apiserver's TokenReview on every request, under the apiserver retry policy (4 tries, 30 s each, 60 s deadline),
  so stormd's `/pods` probe (node-admin token, every 15 s) stalled whenever the apiserver hiccupped (pvetest1/2 on
  12.16: "no answer within 10 s" for ~15 s). Now a review's answer is cached per token (SHA-256): authenticated
  2 min (upstream's webhook cache TTL), refused 10 s; the review is bounded (2 tries × 3 s) and an unanswered or
  failed one is 503 + `Retry-After: 1`, not cached. A token check or answer over 1 s is logged with its path. Docs:
  api.md, README, retries.md.

## 2026-10-10

- **feat:** VM disks on another CSI driver's claim, and their snapshot and restore (#157; a stormblock-csi claim is
  a RAID across servers, so a restore can come from a surviving leg on another node). A VM disk on such a claim (the
  PV `volumeMode: Block`) is staged and published as a raw block for the VMI (recorded under `vm-<uid>`, torn down at
  stop / failed start, swept when the VMI is gone). A VirtualMachineSnapshot takes each such disk as a VolumeSnapshot
  (`vmsnapshot-<uid>-volume-<disk>`, owned by the snapshot) in the same guest freeze as the stormblock group, waited to
  its cut; `storm.io/snapshot-volumesnapshots` records them. A VirtualMachineRestore makes each a claim with
  `dataSource` the VolumeSnapshot (class/modes/size as snapshotted, ≥ restoreSize), no PV, no node; a restore with only
  such disks is any node's (`storm.io/restore-node`). The driver must take snapshots: stormblock-csi#51.
- **feat:** A VMI's multus networks (#241, stormvm#85): `networks: [{multus: {networkName}}]` is one more NIC per
  NetworkAttachmentDefinition in the VMI's sandbox. Each NAD is read first (missing = Pending NetworkNotReady); after
  the default network's ADD each NAD's config is ADDed on `net1`, `net2`, … (`default: true` replaces the cluster's
  network on `eth0`), recorded for DEL (last-first, then the default) across a restart. A NIC whose NAD's IPAM gave an
  address gets DHCP on its own sandbox bridge with no router/DNS (the lease records the bridge, so a restart answers
  there); one with none is watched on its tap in the sandbox. `status.interfaces[]` reports it (binding `multus`, its
  own address) and the launcher Pod carries `k8s.v1.cni.cncf.io/network-status`. stormvm is pinned at b2f88b8.
- **fix:** A VMI on the pod network starts again (#240, stormvm#87): stormvm is pinned by `rev` at c7a7859, whose
  bridge binding reads the sandbox's routes and interfaces from the thread's network namespace. The lock's a88c809 read
  the node's (`/proc/net/route` is the process's), so every pod-network VM failed with "stormbr0 carries the default
  route but has no address". The bump also brings stormvm#60 (`from_kube` refuses VMI keys it does not read, by path).
  stormvm pins its own stormpump at f466116, so the graph has two stormpump packages (nothing crosses between them;
  the plan's spec is versioned bytes) until stormvm#82 names the same rev as ours.
- **fix:** A node service's mirror-pod readiness fallback (#96, used when its stormd does not answer) runs the
  golden's stormd probes, not only the retired `[process.liveness]` (#219): `[process.readiness_probe]`, then
  `[process.liveness_probe]`, then the old table, from the process named as the service first; `http_get` (200–399,
  no redirects, any certificate) or `tcp_socket` (a connect), on the probe's own period, timeout and failure/success
  thresholds. `exec`/`grpc` are not run from the kubelet (said once). A golden on the new tables had no check at all.
  stormd configs are read as TOML (`toml` 0.8, already in the lock through stormvm-spec).
- **fix:** A reboot shows on the Node and on the pods it kept (#239, pvetest2 keep-data reinstall): the first status
  write that finds another `bootID` on the Node says Ready=False (`KubeletNotReady`) and records a Warning `Rebooted`
  Event, and the next says Ready, so the condition's transition is this boot's (it stayed at the previous boot's). A
  pod whose `startTime` is from before this boot gets the time it starts again in this one, and its start timing has
  no `scheduled` (it read `scheduled=5346327ms`, the hour since its bind). The 5 minutes new pods waited were flowsdn's
  CNI ADD answering 500 ENOSPC (flowsdn#374); the 'cilium' DEL in the report was another node's log line.
- **feat:** The kubelet's clone request to sbregistry (the cluster demand, #79) names this node's NVMe host NQN as
  `host_nqn` when it has one (`/etc/nvme/hostnqn`, under `/hostroot` first), so the clone's export admits this host
  alone (#236, stormblock-registry#102, stormblock#212); without one nothing is sent and the engine's default holds.

## 2026-10-09

- **feat:** On a node shutdown every VM's guest is asked to power off at once (#181 item 3, stormpump#144): the kubelet
  watches for the engine's `/run/stormpump/shutdown` marker (written before any workload is stopped) and sends every
  running VM its power-down together, nothing forced, bounded at 3 s; the engine then waits out each guest's grace.
  SIGTERM with the marker does the same and exits; SIGTERM without it is a restart and leaves the VMs running.
- **BREAKING:** `--runtime vm` and `--vmm` are removed, with `vm_runtime.rs` (#13, the owner's choice A): microVM Pods
  are stormvisor's (an OCI RuntimeClass shim stormcos ships), picked per Pod by `runtimeClassName`, which is #204. The
  node-wide microVM runtime never got past Phase 1 (one rootfs template, no guest agent, no CNI in the guest) and
  could not share a node with stormpump Pods or VMIs. Nothing deployed it (stormcos runs `--runtime stormpump`).
- **feat:** Multi-NIC by the Multus standard (#233, stormcos#249): a pod's `k8s.v1.cni.cncf.io/networks` (names,
  `ns/name`, `name@if`, or the JSON list with `interface`/`ips`/`mac`) runs one CNI ADD per NetworkAttachmentDefinition
  (`spec.config`) after the default network, on `net1`, `net2`, … unless named; `v1.multus-cni.io/default-network`
  replaces the default. A missing NAD is a sandbox wait naming it; a failed ADD DELs every network and fails the
  sandbox naming it; teardown DELs extra networks last-first, then the default. `network-status` lists the default
  first, then each attachment (`default: false`). cni: `NetworkConfigList::from_json`, `add_network`/`del_network`,
  `runtimeConfig` by capability. stormpump runtime only. docs/networking.md.
- **feat:** A VM is stopped gracefully (#181): on a VMI delete the guest is asked to power off first
  (`Machine::shut_down`, `system_powerdown` / the power button, within the VMI's `terminationGracePeriodSeconds`,
  default 30 s), and the engine's stop (a power cut to qemu) runs only if it does not. The VMI's grace also rides on
  its machine spec as `shutdown_grace_secs` for the engine's node-shutdown wait (stormpump#56); an engine that
  refuses the newer spec gets it without the field. Lock: stormvm a88c809 (has `shut_down`; main does not build,
  stormvm#81), stormpump cc878b9. Node shutdown's power-down-everything waits on stormpump#144.
- **fix (P0):** A pallet's volume is the one the engine reports mounted at `/p/<path>` (#231, stormcos#488), else
  the root volume's `/etc/stormblock/mounts` (stormcos#259 took `rd.stormblock.mount=` off the command line; the line
  still wins on older releases), else the path's name. cilium-operator (pallet `operator-generic`, volume
  `cilium-operator`) failed "no golden for pallet operator-generic" on 12.05+.
- **fix (P0):** The StorageClass keys stormcos's `stormblock` class has always carried, `kind: clone` and `fsType:
  ext4`, are accepted (#232, stormcos#488): #71 refused them, so every new claim failed on 12.05+, and a class's
  parameters cannot be changed on a running cluster. Other values of the two are refused.
- **feat:** Node and machine stats from the cadvisor library (#21; glennswest/cadvisor `cadvisor-host`, pinned by
  rev): `/stats/summary`'s node CPU is the root cgroup's and its memory is the node's (usage, working set = usage −
  inactive file, available, rss, page faults), not the sum of this kubelet's containers (which left out every node
  service); `/metrics/cadvisor` adds the root container (`id="/"`) to the CPU and working-set families,
  `container_memory_usage_bytes`/`_rss` for it, and `machine_*`. MemoryPressure uses upstream's eviction signal,
  capacity − the root's working set (MemAvailable only when that cannot be read). Containers stay on the CRI. Root
  CPU is read only outside a cgroup namespace.
- **feat:** An image tag selects a golden version (#86, owner's choice A). `image: <component>:<sha12>` (or
  `:golden-<component>-<sha12>`) of a known component, other than the release's, is pulled through the node's
  registry as `registry/<component>:<sha12>` (stormcentral's name for the golden) instead of running the pallet: its
  template is the container root, a miss is the cluster demand (fetched from forge, cached: stormblock-registry#116).
  The release's own version, untagged images, other tags and digests stay the pallet.
- **fix:** A node service's mirror pod takes its state from its long-running stormd processes; one-shots are
  init-like (#226). On 12.03 rustkube-apiserver read `Running (Completed) 0/1` while serving: no process is named
  after the service, so the worst one stood for the container, and nine finished `stormcert-client-*` one-shots
  (stopped, exit 0) outranked the running `apiserver`. One-shots come from the golden's stormd config (`on_exit =
  "stop"`, `restart_policy` OnFailure/Never) or a stop on exit 0; readiness and restarts are every long-running
  process's; a failed one-shot keeps the container not ready, and the `Ready` condition says which process.
- **fix:** A deleted pod's containers are stopped within its termination grace, not a fixed 30 s (#225): the delete's
  `metadata.deletionGracePeriodSeconds`, else `spec.terminationGracePeriodSeconds`, else 30. The app containers
  stop together (one grace for the pod, as upstream), then the sidecars. A 5 s pod whose process ignores SIGTERM was
  killed 30 s after its delete (stormpump medium `grace-kill`).
- **feat:** The built-in driver takes `redundancy`, `spread` and `tier` from the StorageClass (#71, stormblock#151).
  One blank per (size, fs, redundancy, spread), named for them (`pvc-ext4j-1048576m-mirror2-shelf`) and minted with
  the policy, so a claim cloned from it inherits it; a Block claim's raw volume carries the policy and the tier. A
  class naming nothing stays one copy on the shipped blank; an unreadable class waits; an unknown parameter or a
  policy the node cannot place is `ProvisioningFailed` on the claim (a mint 409 that is not "exists" is no longer
  taken as a success). Capacity charges size times redundancy. `tier` on a filesystem claim: a `TierNotApplied`
  Warning until stormblock#377.
- **docs:** Documentation refreshed from the code at 06b91b5 (`git log --since=2026-10-02`). `docs/status.md`
  rewritten: changes since October 2, the owner's decisions and their state, and every gap with its issue.
  configuration.md: the reservation flags, credential waits and serving pair as the code does them (stale lines
  from before #24/#69/#89 removed), no fixed init limit (#126), env-only keys, the test suites as they are. api.md:
  the streaming routes back in the route table, outbound stormd API / stormdrive / health ports, `/vmInstance` as
  stormimds's single source (stormimds#12 decided, #166), `/vmVerb` served. README, metrics.md (own roots since #104,
  QUERY working set), csi.md, BUILD.md (build drives, build VM), event-driven-design.md, presentation.md and
  CLAUDE.md (implementation reference; #56, #95, #118 unblocked and #171 added, #220). Filed #222 (a stormpump
  container's filesystem usage) and #223 (CSI raw block and NodeGetVolumeStats) for promises with no issue.
- **fix:** A pod status write that meets a 409 Conflict re-reads the pod and writes again on its current revision,
  up to 5 tries a pass, instead of failing the pass (#217). The write is made on a revision the apiserver has moved
  past whenever something else wrote meanwhile, our own start-timing annotation PATCH included; the merge is redone
  on the fresh status, nothing is written for a pod that is gone, replaced (uid) or already current.
- **fix(test):** The test container's cleanup no longer deletes its own runner pod (#217). `drain` deleted every pod
  with the run label, the Job's runner included, so each suite killed itself as it finished, the pod never reached
  Succeeded and the Job made a new runner every few seconds (Dell 11.99, short 359af1d2c3, 30ca46356e).

## 2026-10-08

- **feat:** Node services' mirror pods show stormd's supervision (#215, stormd#48). The kubelet reads each
  host-network service's stormd API (port from the golden's `[api] bind`) every 5 s: `/api/v1/processes` gives the
  container status (Running; Waiting `CrashLoopBackOff` / `ContainerCreating`; Terminated with its exit),
  `restartCount` (stormd's + PID 1's), `lastState.terminated`, and Ready from the readiness probe (upstream's
  `ContainersNotReady` when not); `/api/v1/events?since=<seq>` becomes Events on the mirror pod (`Created`,
  `Started`, `Unhealthy`, `Killing`, `BackOff`), one object per stormd event, its count and lastTimestamp patched.
  The #96 health-URL probe is now only the fallback for a service whose stormd does not answer.
- **feat:** Per-container logs at upstream parity (#216). Every container run gets its own `<N>.log` (the next number
  on disk, at least the restart count): init containers and native sidecars no longer reuse `0.log`, so `--previous`
  works for a retried init, a restarted sidecar and across a kubelet restart. The current run and five previous are
  kept, older runs pruned when a new one starts. Rotation as upstream's ContainerLogManager: `--container-log-max-size`
  (10Mi) and `--container-log-max-files` (5), every 10 s, `<N>.log.<YYYYMMDD-HHMMSS>`, older rotations gzip'd, oldest
  deleted; copy-truncate until stormpump offers a reopen. Timestamps and stream per line need stormpump to write
  CRI-format logs: stormpump#129. A node service's mirror pod: `--previous` is its newest finished stormd run, failed
  or exited (upstream's last terminated instance), no longer the newest failed run only (#72).
- **feat:** Every remote call retries (#211, code review). New `pkg/retry` crate, shared by the kubelet, kube-proxy
  and the test container: bounded retry with jittered exponential backoff and a whole-operation deadline per
  dependency (`API`, `ENGINE`, `REGISTRY`, `PEER`, `LOCAL`), `Retry-After` honoured, no retry on a real answer
  (4xx other than 408/429, 501), a POST repeated only when it never left or on 429 unless the caller marks it
  repeatable (named creates, TokenReview/TokenRequest), every retried call's attempts logged, failures classified
  infrastructure vs refused. Routed through it: every apiserver call (kubelet, kube-proxy, test container), the
  stormblock engine client, the registry, stormdrive, CSI node RPCs (idempotent by the spec), stormvm's restore
  client and the snapshot take. Probes, CRI, the ring and CNI exec say why they are not retried. Every call site
  and its before/after: docs/retries.md.
- **chore:** #210 (git dependencies pinned by `rev`, stormcentral#571) tried and reverted (8774f06, 4f3ef17).
  Cargo refuses a `[patch]` that points at a dependency's own URL, so the transitive stormpump/stormcast
  references can only be pinned in stormvm and stormpump (stormvm#82, stormpump#123). No change to the build.
- **fix:** A class blank still being minted is no longer charged against the data slabs (#209). stormblock formats
  a template on `fstemplate-<name>-raw` (unsealed until the seal) and seals it as `fstemplate-<fs>-<name>`; only the
  bare blank name and sealed volumes were treated as sources, so a 1 TiB blank being formatted counted 1 TiB and
  the 1Ti claim that asked for it was refused "not enough room" on a 1.8 TB slab. Every `fstemplate-` volume is
  now a source.
- **test:** `medium`: a size case whose class is above the node's published `maximumVolumeSize` is checked as a
  refusal ("not enough room", pod pinned to the node) instead of waiting the whole mint budget for room that cannot
  appear; four such cases on a 1.8 TB node held the slots for 20 minutes and the 1Ti mint started late (#209).
- **fix:** A node service's mirror pod takes its `startTime` from PID 1's `started_secs` (`CLOCK_BOOTTIME`) against
  `/proc/uptime`, not from `age_secs` (#193): since stormpump#67 assets.json is written only when the table
  changes, so `age_secs` goes stale between writes and the start time would drift and be rewritten every pass.
  `age_secs` stays the fallback for a PID 1 without `started_secs`.
- **feat:** An image's declared `Volumes` are made (#172): read from the registry's golden config, each path no pod
  mount covers becomes a directory in the container's own root, CRI-O's default `mkdir` behaviour (the root is the
  container's private writable clone since #104). Made component by component, never through a symlink.
- **feat:** Container status and image provenance for stormconsole#69/#75 (#130): `lastState.terminated` (each
  container's previous run, kept from its exit through its restart or back-off), `state.terminated.reason`
  (runtime's, else `Completed`/`Error`) and `message`; on stormpump a real `imageID` (`sha256:` from the registry
  record or the release manifest); per-container pod annotations `storm.io/image-resolved.<c>`,
  `storm.io/instance.<c>` (its CoW root volume), `storm.io/golden.<c>`, `storm.io/image-build.<c>`, written at start
  and after each restart; mirror pods get `imageID`, `storm.io/golden`, `storm.io/golden-provenance` and `hostIP`.
  OCI build labels need stormblock-registry#100 (the registry keeps no `created`/`Labels` yet).
- **feat:** Pod network detail for stormconsole#69 (#131). (1) Packets, errors and drops each way beside the bytes:
  `container_network_{receive,transmit}_{packets,errors,packets_dropped}_total` in `/metrics/cadvisor`, and each
  pod's `network` in `/stats/summary` (upstream's shape plus packets/drops). (2) The CNI ADD's result written as
  `k8s.v1.cni.cncf.io/network-status` (Multus's shape, plus prefixes, routes and the plugin chain; the MTU read in
  the pod's namespace when the plugin does not report it); the CNI invoker now records the network and plugins on
  its result. (3) `containerLogs?previous=N`, the run N back (`true`/`1` stays the previous one), for regular pods
  and node-service mirror pods (stormd's failed runs, PID 1's last five).
- **fix:** `pods/log` no longer drops the first three words of every plain line with three or more spaces (#136): a
  line is taken apart only when its first field is an RFC 3339 time and the next two are CRI's (`stdout|stderr`,
  `P|F`) or stormd's (stream, severity); stormpump's lines, which carry neither, come back whole, so test runners'
  spaced JSON results (stormcos_qa, stormlb, stormpump, stormraid) read again. CRI partial lines are joined to the
  rest, and a last line with no newline is returned (a plain read; `-f` once the pod is gone).
- **fix:** Start timing's `scheduled` phase is timed from rustkube's `storm.io/scheduled-at` annotation (the bind time
  in microseconds, rustkube#190) when the pod carries it, and kept in microseconds (`scheduled=4.3ms`), #135. The
  `PodScheduled` transition and `creationTimestamp` (whole seconds, up to 999 ms of truncation: pvetest1's
  "growing" 156→393 ms) remain the fallbacks.
- **feat:** `--system-reserved`, `--kube-reserved` and `--cgroup-driver`, upstream's flags (#24; `--max-pods` was #165,
  `--node-labels`/`--register-with-taints` earlier). Allocatable is now upstream's: capacity less both reservations
  and the hard-eviction line (memory 100Mi, nodefs 10%), CPU in millicores when fractional. **Changed default:** with
  no reservation, allocatable memory is capacity − 100Mi (it was a fixed capacity − 256Mi). With `--runtime cri`
  the cgroup driver is the runtime's (`RuntimeConfig`; a disagreeing flag is ignored with a warning), else the flag,
  else cgroupfs, and every sandbox carries upstream's per-QoS `kubepods` cgroup parent in that spelling (it sent none).
- **docs:** `docs/networking.md`, the node/CNI networking contract (#32): what the node's boot (`ip=dhcp`: address,
  default route, DNS) and the kubelet (registration, sandboxes, CNI ADD/DEL) own, what network-operator and Cilium own
  (install, conflist, Pod routes, masquerade, Services, `NetworkUnavailable`), the pre-CNI sequence under #3's
  decision (Ready at once, host-network Pods start, Pod-network Pods wait on the conflist), and how to tell pre-CNI
  from broken (a node without a gateway is a DHCP/lab matter, never the CNI). Linked from the README.
- **feat:** With `--runtime cri` the kubelet follows the runtime's `GetContainerEvents` stream (#116, upstream's
  evented PLEG) instead of looking at every Pod each `sync_interval`: an event wakes the Pod named by its sandbox
  status (else the Pod holding that container id), every Pod looks once whenever the stream opens (what happened
  while it was closed is not reported), and a dropped stream is reopened on a 1–30 s backoff. Only while no stream
  is open (the RPC `Unimplemented`, or between reconnects) do Pods keep the counted fallback.
- **feat:** The node side of the Kubernetes 1.36 posture (#23, rustkube#37): `nodeInfo.kubeletVersion` reports
  `v1.36.0-rustkube+…` and `kubeProxyVersion` is no longer written (removed in 1.33). A pod asking for an AppArmor
  profile other than `Unconfined` (field or the deprecated annotation) is refused at admission as upstream refuses it
  on a node that cannot enforce one: `Failed`, reason `AppArmor`, Warning Event, nothing started, terminal whatever
  its restartPolicy. A `gitRepo` volume's wait names its 1.36 removal. containerd before 2.0 is refused at startup.
  The unused workspace `k8s-openapi` (v1_32) dependency is dropped (apimachinery keeps its own).
- **docs:** status.md gap rows for #47, #69/#89/#77 and #105 removed (done).
- **fix:** A given `--apiserver` / `APISERVER_URL` wins over the kubeconfig's server even when it equals the default
  `http://127.0.0.1:6443` (#113). The flag has no clap default any more; precedence is decided by whether it was
  given (given → kubeconfig server → default), not by comparing its value with the default.
- **fix:** The Node's `nodeInfo` carries `kernelVersion` (`/proc/sys/kernel/osrelease`), `bootID`
  (`/proc/sys/kernel/random/boot_id`), `machineID` (the node's `/etc/machine-id` at `/hostroot` first) and
  `systemUUID` (`/sys/class/dmi/id/product_uuid`), each `""` only when its file is absent (#78). They were always
  empty, so `kubectl get nodes -o wide` and `sc -o wide` showed no kernel.
- **feat:** The stormblock engine client carries an admin credential for destructive verbs (#105). Since
  stormblock#274 the node token no longer covers deleting a template or a sealed volume; such a call (any non-GET)
  that is still refused with 401 after the node token's reread is sent once more with `$STORMBLOCK_ADMIN_TOKEN` or
  the file at `$STORMBLOCK_ADMIN_TOKEN_FILE` (default `/run/stormblock-admin/admin_token`): the engine's admin token
  or a ServiceAccount token its SubjectAccessReview allows. Read at each use (rotation), never cached or logged;
  absent, the refusal reaches the caller as before and is retried on its next pass. Single-token engines see no change.
- **fix:** A crash-looping container keeps its restart backoff across a kubelet restart (#112): CrashLoopBackOff is
  written to `<state root>/crashloop.json` (wall-clock seconds, atomically, on every change) and read back by the
  restarted kubelet's state recovery. An entry past the 10-minute stable window is forgiven, so not carried; a Pod
  recreated under the same name has a new uid and inherits nothing; a deleted pod's entries go with it.
- **fix:** An init container's log stays readable after it completes (#47): on a runtime whose `remove_container`
  takes the log with it (a CRI runtime), a completed init container is kept until its pod stops, as upstream keeps
  it; on stormpump, whose removal releases the workload and its root but never the log file, it is removed at once.
  `RuntimeService::logs_survive_removal`. (The status half of #47 is since 4fefda1/ece4211.)
- **test:** medium's size cases run three at a time, the largest first (#64): all twenty at once (every class blank
  a format, claims up to 16Ti and 1Pi) took the node's apiserver down on two runs (fff1f4d9d9, 63a3c5201b).
- **feat:** Pod CPU requests are cgroup weights among Pods (#57, the owner's choice on #106: OpenShift's shape):
  each container runs in its pod's QoS group (stormpump#68: `pods`, `pods/burstable`, `pods/besteffort`), its
  `cpu.weight` upstream's conversion of its request, and the kubelet sizes the `pods` group from the node's CPUs and
  `besteffort` at the floor at start. Container memory is the engine's working set (stormpump#64) when given.
- **build:** the lock moves stormpump 795b92e → 13cf2c9 and stormcast 2bcdafc → 3cec734 (stormvm unchanged). An
  engine before stormpump#68 refuses a spec with a group, so this ships with golden-stormpump-accd1a3e8e61.
- **feat:** A node service's lifecycle as Events, completed (#50): a service seen for the first time is `Started`
  (with its own start time) unless its mirror pod already shows that run, so one started since the pod was written
  is announced and a kubelet restart re-announces nothing; a non-zero exit or a signal is a Warning `Failed` with the
  exit and output tail (a clean one stays `Stopped`); down at first sight while the API says running is reported.
- **feat:** The node half of volume expansion (#42): a claim the control plane grew (`NodeResizePending` /
  `FileSystemResizePending`, PV past the claim's capacity) has its filesystem grown by `NodeExpandVolume` on the
  published path, then its status finished as upstream's kubelet does (new capacity, `Resizing` and
  `FileSystemResizePending` gone, `allocatedResourceStatuses` dropped) with a `FileSystemResizeSuccessful` Event;
  a refusal is `FileSystemResizeFailed`, retried. Driven by claim events. ReadWriteOncePod (the other half) since v0.8.0.
- **feat:** Each stormblock PV carries its storage placement (#60): `storm.io/volume-id`, `storm.io/golden`,
  `storm.io/redundancy`, `storm.io/health`, `storm.io/rebuild`, `storm.io/drives` (wwn, serial, model, node, shelf,
  bay, health) and `storm.io/raid-partners` (array members and their state), labels `storm.io/shelf`,
  `storm.io/redundancy`, `storm.io/health`; Events on change (VolumeDegraded/VolumeHealthy, RebuildStarted/Finished,
  VolumeMoved, RaidPartnerChanged). stormblock's per-volume placement joined with stormdrive's drive locations on
  WWN or serial; refreshed on engine volume changes and every minute; only changes written. `STORMDRIVE_URL`.
- **feat:** Each stormpump workload's cgroup → pod/container identity, for cadvisor (#84): one JSON file per workload in
  `/run/rustkube/workloads/<cgroup>.json` (cgroup from `/proc/<pid>/cgroup`, init pid from QUERY's info block, kind
  container | sandbox, `reports_network` on the pod-network sandbox, namespace/pod/uid/container/id/image, CRI labels
  with upstream's `io.kubernetes.*`, annotations), written at start, removed at removal, stale ones swept at start.
  cadvisor had only an opaque `id` for every stormcos pod. A VMI's hypervisor too (kind `vm`, `kubevirt.io/*` labels,
  network reported on the pod network). `RingClient::query_info`. cadvisor's mount of the host `/run` is stormcos#391.
- **feat:** A pod waiting on the network says why in an Event too (#3), as upstream: Warning `NetworkNotReady` with no
  CNI config, Warning `FailedCreatePodSandBox` with the plugin's words when CNI ADD fails. Only the container's waiting
  message (and the kubelet's log) said it before.
- **docs:** Node Ready is not gated on the CNI (owner's decision on #3); the node side Cilium needs verified live on
  server3 (11.91): pod-to-pod on one node, endpoint released on delete, a sandbox that fails rather than starts
  addressless with the agent gone, and the pod starting by itself once the agent is back.
- **feat:** Events on the claim while its size-class blank is made (#70): Normal `Provisioning` while the blank is
  minted or formats, Warning `ProvisioningFailed` with stormblock's words when a mint or clone is refused, Normal
  `ProvisioningSucceeded` once cloned. Only the pod's FailedMount said anything before; the console showed "a
  stormblock fault" and no reason. (The wait for a formatting blank and the bounded mint landed with #63 and #99.)
- **fix:** An image the node's registry has no golden of is asked of the cluster, else fails its pull with the
  registry's words (#79). The kubelet sent `remote_image`, which sbregistry dropped, so such an image 404'd; and
  #104's `GET /v1/goldens` did not start sbregistry's cluster fetch. A 404 golden now posts the clone route as the
  demand: 503 "fetching it from the cluster" / 404 "push the image" are ErrImagePull, retried on the back-off; a
  clone minted because the golden became ready meanwhile is deleted at once. stormblock-registry#98 asks for a
  demand that mints nothing.
- **feat:** Every container runs on its own root (#104, the owner's rule): a copy-on-write clone of its image's
  sealed golden, made at create (engine volume `ctr-<container>`, attached over ublk, mounted by PID 1 at
  `/run/stormpump/roots/<container>`), and detached and deleted with the container; a restart gets a fresh
  clone. Before, every container of an image ran on one directory (the pallet's mount, or the single clone a
  pull made per image), so containers wrote each other's roots. A pull now clones nothing: it finds the image's
  golden (a pallet: `<volume>.golden` in the slab, else the mounted volume's sealed parent; a pull: the
  fstemplate in sbregistry's golden record, `template:<name>`). The per-image registry clone and its binding
  (#143) are gone. A failed create removes its clone; roots nothing holds are deleted when the kubelet starts.
  `readOnlyRootFilesystem` waits on stormpump#108 (the root is private and writable until then, and logged).
- **feat:** A node service's last exit and output on its mirror pod (#82). PID 1 keeps them in assets.json
  (stormpump#51); the kubelet read them only for pods/log. The mirror's container now carries
  `lastState.terminated` (exit code, or 128 + the signal; `signal`; reason `Error`; `message` = the last output
  lines within 80 lines / 4 KiB), a stopped service the same on `state.terminated`, and the `BackOff`/`Stopped`
  Events end with the exit and the tail. A new exit is a change the mirror writes.
- **fix:** The #85 change compiles: `watch_for_node`'s per-placement closure no longer moves the node name it
  still passes on, and `assigned_to`'s helper is a function, not a closure returning a borrow (build-failure #188).
- **fix:** A Pod held back by a claim a VM on this node is using says why (#80). Admission already reserves a
  VMI's claims exclusively (since #100), so the Pod was never started against the guest's disk, but it sat with
  no status and no Event. It is now Pending with its containers `ContainerCreating` and the reason ("claim ns/c is
  a disk of VirtualMachineInstance ns/vm on this node"; a ReadWriteOncePod holder or a reclaim is named the same
  way), with a FailedMount Event; the VM's release wakes it.
- **feat:** The Node says whether it can run a VM (#65). A test in a Job has no /dev/kvm and could not tell a
  VM-capable node through the API. With the stormpump engine the kubelet checks KVM each heartbeat
  (`/sys/class/misc/kvm`, else a `/dev/kvm` or `/hostroot/dev/kvm` that opens read-write) and reports
  `devices.kubevirt.io/kvm: 1k` in capacity and allocatable, as KubeVirt's device plugin does, plus the labels
  `storm.io/kvm=true` and `kubevirt.io/schedulable=true`. The labels are written at registration and patched on an
  existing node whenever they change; without KVM the resource goes, `storm.io/kvm` is removed and
  `kubevirt.io/schedulable` is `false`.
- **fix:** A VMI placed by hand with `spec.nodeName` is started (#85). The kubelet listed and watched VMIs by
  `status.nodeName` only, and filtered what came back on it too, so the `spec.nodeName` half of its own
  assignment rule never saw anything. It now lists and watches both fields, merges them by uid and keeps what
  rustkube's scheduler places here (`status.nodeName` when set, else `spec.nodeName`: a stale `spec.nodeName` no
  longer claims a VMI the scheduler put elsewhere). A hand-placed VMI gets `status.nodeName` written when it is
  taken (status merge patch, uid-guarded). The unused `watch_for_node` built its watch URL with spaces in it.
- **fix:** A renewed client certificate is presented without a restart (#77). The apiserver client took
  `--client-certificate`/`--client-key` once, so a kubelet that ran past stormcert's renewal (80% of 365 days)
  kept presenting the old one until it expired. With a CA and verification on, the client's TLS now asks a
  resolver for the pair on each handshake, shared by every clone of the client; the pair's directory is watched
  (and looked at hourly) and the resolver swapped when the bytes change, after checking the key matches the
  certificate.
- **fix:** A node service's mirror pod is Ready only while the service answers (#96). It read Running and Ready
  whenever PID 1 had the process up, so stormstorage refusing `:9093` on 11.50 looked healthy to the console, test
  runs and release gates. The kubelet now reads each host-network service's own liveness URL from its golden's
  stormd config (the check stormd restarts it by) and asks it every 10 s; three failures in a row make the pod
  Running but not ready (`Ready=False`, reason `Unhealthy` with the failure, a Warning Event), one answer ready
  again.
- **feat:** A VM's verbs on `:10250` (#94): `PUT /vmVerb/{ns}/{name}/{verb}` hands `pause`, `unpause`, `softreboot`,
  `reset`, `status`, `freeze`, `thaw` (KubeVirt's `unfreeze` accepted) and `snapshot` to stormvm's mounted router,
  behind the server's auth with the same handover as the console doors (now one `to_console`), the verb's query
  forwarded without `token`. `migrate`/`receive` are refused (migration is the VMI status's, #40). For the
  apiserver's `subresources.kubevirt.io` verbs (rustkube#141).
- **feat:** `kubectl logs` on a node service not run by stormd (stormblock, the registry, timesync) reads its live log
  (#87). stormpump#90 lists each asset's last runs in `assets.json`, each naming its `w<id>.log`; the kubelet now
  serves the running run's files (rotated part first, `-f` follows the live one) and, for `--previous`, the newest
  ended run's. `last_output` stays the fallback for a PID 1 without runs.
- **fix:** The `:10250` serving pair is reloaded when stormcert renews it (#89). It was read once, so a pair renewed at
  boot after the kubelet started (stormcert#14) was not served until the next restart. `--tls-cert-file`'s directory
  is now watched and the pair reloaded in place when its bytes change (a half-written pair leaves the previous one
  serving). The log says which pair is served, configured or self-signed. A named pair that is missing already waits
  and then exits, never falling back (#69).
- **fix:** kube-proxy deletes stale UDP conntrack entries (#147). It rewrote the DNAT when a Service's backend went
  but left conntrack, so a long-lived UDP socket to a ClusterIP (a DNS client of kube-dns) kept reaching the
  replaced pod for 30–120 s. After an apply it now runs, as upstream, `conntrack -D -p udp --orig-dst <clusterIP>
  --dst-nat <old ip>` per removed UDP endpoint (and `--dport <nodePort>` for NodePorts), and clears a UDP
  ClusterIP when it gains its first endpoint. "0 flow entries" is not an error; a node without the `conntrack`
  binary warns once. (No stormcos edition runs kube-proxy, #145/#155; the binary ships.)
- **docs:** README: `stormvm serve` on `127.0.0.1:9095` is not a developer-only convenience (#123, stormcos#65). It
  ships on every node as a stormcos service golden, and stormconsole's VM plugin uses it for serial and VNC
  consoles; it reads the same `/run/stormvm` registrations as the kubelet's `vmConsole` route.
- **perf:** A stormpump exit wakes only its own workload (#115). Each exit woke every Pod and VMI worker and queued
  a full list sync of the node's pods, so the work grew with the workloads on the node rather than with the one that
  ended. The ring now broadcasts the exiting handle; a router maps it to its pod (container → sandbox → uid,
  `RuntimeService::pod_of_workload`) or its VMI (`VmManager::uid_of_handle`) and wakes that worker alone. A handle no
  record names (an adopted workload) or a lagged channel wakes every workload, as before.
- **fix:** An init container runs until it exits (#126). The kubelet stopped any init still running after a fixed
  120 s (`DeadlineExceeded`, exit -1), so a migration or a long copy could never finish. Now the pod's
  `activeDeadlineSeconds` (from its startTime) is the only deadline; past it the init is stopped and reported
  `DeadlineExceeded` and the pod is Failed. The wait holds no worker on either path (the non-admission one slept
  500 ms at a time). A running pod's `activeDeadlineSeconds` is #185.
- **perf:** A pod's probe pass no longer rewrites an unchanged status (#141, #138 follow-up). The skip compared with
  the watch's copy of the pod, which a second after a start was still the pre-Running object, so the unchanged
  Running status was written again, on a worker, on a stale revision. The kubelet now keeps per pod the status the
  apiserver acknowledged and the revision it answered with; while the watch's copy is still at the revision that
  write was made on, the write is what is compared with and its revision what the next write is made on. New
  counter `kubelet_pod_status_writes_total{result="written|skipped"}`.
- **fix:** A start error no longer ends a pod with no container state and a 404 log (#133, stormcos_qa short on
  C2NR0Q2 10-02, triggered then by #103). An image that will not pull waits as `ErrImagePull` →
  `ImagePullBackOff` and is pulled again after a 10 s–5 min back-off (the failed pull was cached for the pod for
  good); a container that will not be created waits as `CreateContainerError`, one that will not start as
  `RunContainerError`, or under `restartPolicy: Never` ends the pod with that container terminated `StartError`
  (exit 128). An unreachable runtime is a wait. Any other failure (an init container's) reports the init statuses
  and the apps `PodInitializing`. A partial start is torn down before the next try, which waits its back-off however
  the pod is woken. `logs` on such a pod answers 400 with the reason.
- **feat:** Native sidecars (#111): an init container with `restartPolicy: Always` is started in its slot and the
  next init goes once it has started (running, startupProbe passed), with no init deadline; it runs for the pod's
  life, probed and restarted (Always, whatever the pod's policy; an early exit is a restart with back-off, never a
  failed pod), and is reported in `initContainerStatuses` with `started`, `ready`, `restartCount` (and a `waiting`
  state). It counts in `Initialized` once started and in `ContainersReady`/`Ready`, but not in the phase: a
  Never/OnFailure pod finishes with its apps and its sidecars are then stopped, last declared first. Deletion
  stops the apps first, then the sidecars in reverse order. Before, a sidecar blocked the start until the 120 s
  init deadline killed it.
- **fix:** A container's stop grace reaches the engine (#174). `RingClient::stop` put it in `inline_a`, in seconds;
  stormpump's STOP reads `inline_b`, in milliseconds (0 = its 30 s default), so every stop waited 30 s before the
  SIGKILL whatever `terminationGracePeriodSeconds` said (seen in stormpump's medium suite: a 5 s grace killed at
  30.06 s). Now `inline_b = grace × 1000`, and a grace of 0 is `FORCE`.
- **perf:** A pod's claim no longer waits for its PV and binding to be written (#95). On 11.91 (pvetest1,
  server3) the kubelet's claim start was 0.5–0.7 s cold and 1.5–1.7 s warm, and its `bind` (an engine volume
  listing, the PVC read, the PV written, the claim written) was 150–220 ms of it. The pod needs the attached
  device, not the objects, and the control plane's binder has normally bound the claim already, so the bind now
  runs as its own task after the attach. The VM path still binds before it returns. `claim/<volume>/bind` is
  absent from a pod's start timing.
- **feat:** `--max-pods` / `MAX_PODS` (#165, owner's option A on rustkube#205): the node's `capacity.pods` and
  `allocatable.pods`, fixed at 110 before, are configurable (default 110, upstream's). stormcos sets 250. On
  pvetest1 a 100-Pod burst waited ~60 s on the 110 the scheduler held the node to.
- **feat:** A pod mount's `mountPropagation` reaches the engine (#81): `spec_for` maps `cri::MountPropagation`
  onto stormpump's `Mount.propagation` (stormpump#35), so Cilium's HostToContainer mounts are `rslave` and a CSI
  node plugin's Bidirectional `/var/lib/kubelet` is `rshared` (privileged only, as before). Lock: stormpump
  30a76d3 → 795b92e, stormvm dc1b7ea → 180fa13, stormcast 801f822 → 2bcdafc (stormvm#65 made them compatible).
- **fix:** An emptyDisk VMI starts again (#164): the stormvm bump brings b5979ef, so an `emptyDisk.capacity` (and a
  dataVolume's request) reaches stormblock as a byte count, which it reads, instead of `64Mi`, which it refused.
- **feat:** `kubectl port-forward` is served (#56): `/portForward/{ns}/{pod}` upgrades to SPDY/3.1
  (`portforward.k8s.io`) or to a WebSocket tunnelling SPDY (`SPDY/3.1+portforward.k8s.io`, a newer kubectl's
  first try), pairs each request's error and data streams, connects to `localhost:<port>` inside the pod's network
  namespace (the node's for hostNetwork) and splices. New `spdy.rs`: a SPDY/3.1 server session (header blocks
  inflated with the SPDY/3 dictionary through miniz_oxide's core, written as stored blocks; SYN_REPLY per stream,
  PING echo, RST, GOAWAY; no flow control, as spdystream does none). `/exec` and `/attach` now answer 501 naming
  stormpump#103 (the engine cannot run a process in a running container) instead of 404. server.rs's module doc
  no longer points them at #7 (#127).
- **fix:** The image's config is applied under the pod spec on stormpump (#98). argv was `command` + `args`
  only, so an args-only container (CoreDNS's `-conf …`) exec'd its first argument, a container with no `env`
  got no image `PATH`, and every container ran as root. Now, from sbregistry's golden record (`config`, asked
  once per image root): `command`/`args` over `Entrypoint`/`Cmd` by CRI's rules, the image's `Env` under the
  pod's, `WorkingDir` and `User` (numbers or names from the image's `/etc/passwd`/`/etc/group`) when the pod
  leaves them unset. `runAsUser`/`runAsGroup`/`runAsNonRoot` are read (container, else pod) and applied; the CRI
  gRPC path forwards the first two. An image with no known config (the boot goldens, until
  stormblock-registry#58) whose argv would be empty or start with a flag is refused, naming the image. emptyDir
  is created 0777, as upstream.
- **feat:** Start timing takes a claim apart (#95): `claim/<volume>/lookup` (PVC, PV, existing volume, room),
  `claim/<volume>/blank|clone|raw` (how its volume was made, absent when it existed), `claim/<volume>/attach`
  (ublk) and `claim/<volume>/bind` (PV written, claim bound), in the annotation, Event and log line, with
  histograms `claim/lookup`, `claim/make`, `claim/attach`, `claim/bind`. The 4–67 s claim bind+mount samples had
  only the one `volume/<name>` number.
- **docs:** `--no-cni`'s help no longer says pods use host networking (#3): a pod that is not hostNetwork still
  gets an isolated namespace, with loopback only and no address. The startup warning says the same.
- **test:** A host-network pod's sandbox is made with a CNI configured and no config present (no namespace, no
  ADD), and a pod-network pod on the same node waits with `NetworkNotConfigured`, making nothing (#3, item 5).
- **feat:** Start timing takes `sandbox` apart (#139): `sandbox/acquire` (stormpump `SandboxAcquire`),
  `sandbox/cni` (the CNI ADD with the plugin's exec), `sandbox/status` (the address read) and `sandbox/other`
  (the rest), in `storm.io/start-timing`, the Event, the log line and
  `kubelet_pod_start_phase_duration_seconds{phase}`. server3's 265 ms–2.3 s `sandbox` (stormblock#264) was read as
  a stormblock clone; the step makes none, and the next measurement names which part is slow. The stormpump
  runtime reports its steps in the sandbox status (`PodSandboxStatusInfo.made`); a CRI runtime gives status and
  other only. Written only when the attempt made the sandbox.
- **fix:** A credential file named on the command line is waited for (60 s) and its absence is fatal, never
  skipped (#69). `--client-certificate`, `--client-key` and `--token-file` were read once and dropped when
  missing, so a kubelet started before stormcert wrote its pair, or given a mistyped path, ran as
  `system:anonymous` (cluster-admin on sno, 403s elsewhere). Only `--apiserver-ca` was waited for. The same
  wait now covers `--kubeconfig`, `--tls-cert-file`/`--tls-private-key-file` (a missing pair became a
  self-signed one) and `--server-token-file`. An empty file counts as not written yet. The error names the flag.

## 2026-10-07

- **chore(build):** Removed `scripts/build-golden.sh` (#51). It was a second golden builder (root on dev,
  bin-only output) beside the platform's stage recipe, which is the only release path:
  `stormcentral component stage rustkube-node`. Nothing called it. README and BUILD.md updated.
- **fix:** `/vmInstance` no longer answers from a cache the apiserver has not confirmed (#156). A node cut off
  from the apiserver kept handing out the identity its last cache placed here, while the control plane could
  move the machine or give its address to another. The kubelet now records when it last heard from the
  apiserver (a renewed node Lease, or a VMI LIST); past `--metadata-max-staleness` (`METADATA_MAX_STALENESS`,
  default 40 s, the Lease duration; 0 is unbounded) a machine found here answers 503 + `Retry-After: 5`. An
  address with no machine here stays 404. `NodeReporter::heartbeat` returns whether the Lease was renewed.
- **docs:** No stormcos edition runs kube-proxy (#155): README, BUILD.md, status.md, the presentation and
  CLAUDE.md said the flowsdn edition ran it as a DaemonSet. The owner chose flowsdn's own Services (#145;
  stormcos#265 removed `65-kube-proxy.yaml`, flowsdn#292). kube-proxy stays in the golden.

## 2026-10-06

- **test:** short, medium pod cases and long (#61). short (< 2 min): Node Ready with a recent heartbeat and no
  pressure, a pod runs to Succeeded with a pod IP and its log reads back, a container's exit code 3 is
  reported, a running pod is deleted within 30 s. medium, with or without the storage class: OnFailure restart
  with the previous log, init container before the main one, ConfigMap volume + configMapKeyRef + fieldRef env,
  a missing image waits as ErrImagePull/ImagePullBackOff. long: waves of pods at 80% of the node's free pod
  slots (every fourth with a 16Mi claim), p50/p95 start, drain and residue per wave; a slowdown or residue
  fails the wave. Pods are pinned with `spec.nodeName`; new workload modes `echo`, `exit`, `sleep`,
  `fail-once`, `write-file`, `expect-file`, `expect-env`. `test/requires.toml` declares [short] and [long].
- **fix:** `securityContext.capabilities.drop` is parsed (`ContainerConfig.drop_capabilities`) and sent to a CRI
  runtime (`Capability.drop_capabilities`); only `add` was (#118). The stormpump ring path still forwards
  neither: its `Spec` has no capability field until stormpump#47.
- **fix:** A container removal the engine refuses is finished by the runtime (#90): `WorkloadRelease` is
  refused while the workload runs, and a stop only signals, so a removal right after a stop (a restart, an
  init container past its deadline) was refused and its caller dropped the error. The record (workload,
  cgroup, volume handles in PID 1; the sandbox it occupies) stayed for good, and the pod's sandbox removal
  waited on it. Now the record is kept, hidden from the kubelet (not listed, NotFound), and the removal is
  tried again on the workload's exit, at least every 10 s, and before its sandbox is removed.
- **docs:** presentation: #143 and #90 are no longer open P1s.
- **fix:** A pulled image's registry clone is bound (#143, stormblock#267): after the attach and mount,
  `POST /v1/clones/{id}/bind` with consumer `kubelet/<node>/<image>`. It stayed `claimed`, and sbregistry
  reaps a claim older than 900 s as abandoned, under the mounted image. A pull first asks the registry for
  the clone bound to that consumer (`GET /v1/clones?consumer=&state=bound`) and reattaches it, so a kubelet
  restart does not mint (and leak) a second one; a failed lookup fails the pull rather than minting. A
  refused bind keeps the image usable and is asked again on its next pull. Pulls of one image are
  serialised. Releasing a pulled image needs an image GC: #161.

## 2026-10-05

- **docs:** presentation: the launcher Pod (rustkube#203) moved from Planned to what works; pod-network VMs'
  live proof is stormcos_qa#18 (#55, #88).
- **fix:** A VMI's launcher Pod is the one on this node (#152): during a live migration rustkube gives the
  target node its own launcher (rustkube#203, `kubevirt.io/migrationJobUID`), and `launcher_for` took the
  first live one, so a target could have named the source's Pod in its CNI ADD and status.
- **docs:** `docs/presentation.md`, a 12-slide Marp deck on rustkube-node's purpose and functionality (#55):
  what it is, where it sits in stormcos (stormcentral's relationships), how it works, what it does today
  (Pods, storage, VMs, node services), interfaces, shipping, planned work on its own slide, and status.
- **feat:** ServiceAccount tokens are bound to their pod (#122, rustkube#182): kube-api-access asks
  `expirationSeconds: 3607` and `boundObjectRef` (the Pod's name and uid); a projected
  `serviceAccountToken` passes its own `expirationSeconds` (default 3600) and the Pod. Each token file is
  written again (atomically) at 80% of the life the apiserver granted, and forgotten with its pod. The
  unbound request is gone.
- **feat:** `/vmInstance/{address}` answers a host-network workload (#122): from a node address, with the
  workload's ServiceAccount token in `X-Storm-Workload-Token`, the kubelet TokenReviews it and answers for
  the pod the token is bound to (`storm.io/kind: Pod`) when that pod's object has the token's uid, is on
  this node and is not ending. No token, or any other answer, is the refusal as before.
- **feat:** `VirtualMachineRestore` (#53, owner's option A on #109): by the node that took the snapshot,
  once the snapshot is Succeeded and the VM stopped, every disk but cloud-init gets a new volume from its
  group member, a bound Block PVC/PV pair pinned to this node, and the VirtualMachine's template volume is
  rewritten to that claim; `status.complete` with `restores`, Events, errors written once. A taken
  snapshot records `storm.io/snapshot-disks` (disk → volume id) with its claim, which a restore needs.
  New direct dependency `stormvm-block` (already in the lock).
- **feat:** A pod-network VMI adopts its launcher Pod (#88, owner's choice B; the Pod is made by
  rustkube's VM controller, rustkube#203): the VMI waits for a Pod labelled `kubevirt.io: virt-launcher`
  and `kubevirt.io/created-by: <vmi uid>` and owned by it; the CNI ADD names that Pod, so Cilium labels
  the endpoint from it; the kubelet writes its status (`Running`, `podIP`, Ready; `Succeeded`/`Failed`
  at the end) so Services select the VM; such Pods never reach the pod manager, wake their VMI when
  they appear, and are confirmed deleted (grace 0, uid precondition) once no machine of their VMI runs.
- **fix:** The test container runs under stormcentral's real runner (#97; found checking #91). The runner
  builds the Job itself, so: the workload image is the run's own pod's (`test` container), else the
  standard's `test-rustkube-node-<suite>:<commit12>`, with `RUSTKUBE_NODE_TEST_IMAGE` only an override;
  `STORM_NODE` is an address, so the Node's name is resolved from the node list; `test/requires.toml`
  declares the medium suite's cluster reads (nodes, PVs, PVCs, StorageClasses, CSIStorageCapacities).
  `node-volumes-restored` reports skip: a test may not delete kube-system's claims (cluster reads only).
  `test/rustkube-node-test.yaml` is marked reference only.
- **feat:** Claims are charged their full size class against the node's stormblock data slabs (#62; owner
  policy #108: class size at bind, overcommit ratio 1.0, class-sized clones). The node publishes
  `CSIStorageCapacity` `kube-system/stormblock-<node>` (room left, `maximumVolumeSize` = the largest class
  that fits) on volume changes and every 60 s; a new claim volume that does not fit is refused at
  provision (the pod waits with the numbers; check and create serialized); gauges
  `kubelet_stormblock_data_bytes{kind}` / `kubelet_stormblock_data_used_percent`, and a `SlabFilling`
  Warning on this node's stormblock PVs past the alert percent. New flags `--storage-overcommit` (1.0),
  `--storage-reserve-percent` (5), `--storage-alert-percent` (85). The scheduler reads the object once
  stormcos#151 sets `storageCapacity: true`.
- **test:** medium `pvc-overcommit-refused` runs (#62): a Block claim one class above the test node's
  `maximumVolumeSize`, pinned to the node, must wait with the reason and never bind.
- **feat:** A VMI on the pod network gets its own sandbox (#88, stormvm#16): a stormpump network
  namespace and a CNI ADD (container `vm-<uid>`), its NICs realised in it (the bridge binding gives the
  guest the pod IP and MAC), the hypervisor spawned inside it, and a DHCP responder per bridged NIC
  (pod IP, gateway, cluster DNS, ClusterFirst search, hostname). `status.interfaces[]` reports the pod
  IP from the start and the binding stormvm chose (`made.binding`; `binding_of` is gone). The sandbox
  is recorded under `/run/rustkube-node/vm-network/` before the ADD, released (CNI DEL + sandbox
  release) when the machine ends, on a failed start and at deletion, and restored (DHCP) or released
  after a kubelet restart. No CNI yet is a wait, as for a pod.
- **fix:** Every node's service volumes are represented (#59, owner's naming on #107): the PVC is
  `kube-system/<volume>-<node>` and the PV `storm-<volume>-<node>`. Before, the names were the same on
  every node, so only the first node to write them had objects and the others logged a warning. No
  migration: a pair under the old unqualified names is left as it is; the mirror now decides a volume
  "went away" by the volume a claim names (`storm.io/volume`), not by the claim's name, so it does not
  delete those old claims either.
- **test:** medium suite `node-volumes-pairs` and `node-volumes-restored` (#59): every claim mirrored for
  the test node is a node-qualified, Bound pair whose PV names it by uid with matching kind/component
  labels, and a deleted claim comes back with its PV naming the new uid. The Job's ClusterRole may read
  PVCs and delete them (one mirrored claim; its PV is Retain).
- **feat:** The PVC ladder reaches 1 PiB (#67): classes 4Ti, 16Ti, 64Ti, 256Ti and 1Pi after 1Ti (x4
  steps, still the quota). Each class names its filesystem; all are ext4 (owner, #67; stormcos#91).
  64Ti, 256Ti and 1Pi are raw block only until stormblock carries a formatter that can lay them down
  (mkfs.ext4.rs#10 memory, #9 inode wrap; stormblock#289): a filesystem claim rounding to them waits
  with that reason and names `volumeMode: Block`. Blanks are minted with the class's filesystem and
  its size in MiB (stormblock's sizes have no `P`).
- **feat:** Raw block claims (`volumeMode: Block`, #67): a plain thin stormblock volume of the class's
  size (no template, no mkfs), attached over ublk, bound as the device at the container's
  `volumeDevices[].devicePath`. A Block claim in `volumeMounts` or a Filesystem claim in
  `volumeDevices` waits with the reason. The PV the node writes carries the claim's `volumeMode`
  (the control plane's provisioner does not yet: rustkube#201). PV capacities read `Pi`.
- **test:** medium suite: 4Ti and 16Ti classes, Block claims of 1Mi, 20Ti and 1Pi through
  `volumeDevices` (the device exactly its class), a 20Ti filesystem claim refused naming Block, and
  above-ladder moved to 2Pi.
- **fix:** Guest metadata (`/vmInstance/{address}`) answers only for a machine whose VMI places it on this
  node (#119, stormcos#54): the cached object must exist, not be terminating, carry the machine's uid, name
  this node in `status.nodeName`, and not have completed a migration to another node. Before, the local
  record alone decided, so a machine that moved, or a stale record whose object was gone, still answered,
  and an address reused elsewhere could resolve to its predecessor. Each machine's cached object is
  refreshed by its own reconcile, not only by the next full list. A cluster without the VMI CRD is no
  longer "cold" for ever (404, not 503).
- **perf:** `/vmInstance` finds the machine through an address → uid index kept with the machine records
  (re-indexed on every change to a machine), not by scanning every machine and NIC under the lock. An
  address two live machines here both claim answers 404 rather than either of them.
- **perf:** A pod scheduled before the CNI agent is up starts as soon as its config appears (#148, Dell
  on 11.79: coredns 16 attempts over 27 s, CNI → all pods 20–27 s per boot). With no conflist the stormpump
  runtime no longer acquires and releases a sandbox per attempt (the config is checked first), and the pod
  is no longer retried on a backoff that reached 10 s: the kubelet watches `--cni-conf-dir` (inotify) and
  wakes exactly the pods waiting for it, with a 10 s fallback. A CNI ADD that fails once the config is
  there (agent not serving yet) is retried on a backoff from its own first failure (1 s at first), not from
  when the pod was first seen. The cilium agent's `attempts=10` is its staged init containers (hostNetwork,
  woken by each exit), not a network wait.
- **feat:** kube-proxy talks to a TLS apiserver with a token (#145, for stormcos#265: the flowsdn
  edition has no Service datapath and runs this kube-proxy as a DaemonSet). `--ca-file` /
  `KUBE_PROXY_CA_FILE` and `--token-file` / `KUBE_PROXY_TOKEN_FILE` default to the pod's
  ServiceAccount (`/var/run/secrets/kubernetes.io/serviceaccount/{ca.crt,token}`) when present;
  the token is re-read on every request (projected tokens rotate). New optional `--cluster-cidr` /
  `KUBE_PROXY_CLUSTER_CIDR`: ClusterIP traffic from outside the pod CIDR is masqueraded.
- **fix:** kube-proxy's rules are entered: `PREROUTING` and `OUTPUT` jump to `KUBE-SERVICES` and
  `POSTROUTING` to `KUBE-POSTROUTING`, checked after every restore and inserted when missing
  (before, nothing reached the chains it wrote). `iptables`/`iptables-restore` wait for the
  xtables lock (`-w 5`).
- **fix:** kube-proxy no longer removes every rule when the apiserver refuses it: a non-2xx answer
  or a body with no `items` is an error, and the rules on the node stay as they were.
- **fix:** kube-proxy rewrites the rules when a backend changes at the same count (a replaced pod at
  a new IP kept the old DNAT), and applies them again every 60 s; unchanged rules are not rewritten
  every 5 s.
- **fix:** kube-proxy keeps both halves of a port served on two protocols (kube-dns 53/UDP and
  53/TCP collided, so one had no rules), matches Endpoints ports to Service ports by name (a
  multi-port Service got one target port for all), takes every subset, and drops backends whose
  Endpoints are gone.

## 2026-10-03

- **fix:** A claim stormblock will not clone says why (#140, Dell C2NR0Q2 on 11.76: every claim
  waited forever on "stormblock would not clone pvc-ext4j-64m to pvc-…", which could not be
  debugged without the node's engine token). The template clone, attach and snapshot-clone POSTs
  carry stormblock's status and `error`, or the transport error ("no answer within 60 s"), into the
  pod's wait and FailedMount Event; a transport error was not logged at all before. A clone refused
  because the template itself is broken (its sealed volume missing or not sealed, no sealed
  snapshot) deletes the template and mints it again instead of meeting the same refusal on every
  retry.
- **perf:** Pod starts no longer queue behind 8 workers (#138, pvetest1 on 11.72: over 173
  pods `wait` was 2.4 s p50, 3.6 s p90, 9.3 s max, for ~250 ms of work). The one Pod/VMI executor
  ran a fixed 8 passes at once, and a start pass held its worker through the sandbox, the status
  PUT and the start-timing annotation PATCH. New `--pod-workers` / `POD_WORKERS`, default 16 per
  CPU, at least 32 and at most 256. The annotation PATCH is written off the worker. Each pass no
  longer clones every pod's state to look for an adopted pod without its spec.
- **feat:** `storm.io/start-timing` adds `workers=<busy>/<limit>` (the executor's passes running
  when the start began) and `pending=<n>` (pods seen here and not yet started) (#138).
- **fix:** A finished Pod gives its pod IP back (#137, pvetest1 on 11.72: of 1,000
  `restartPolicy: Never` pods, 250 reached `Succeeded` and the rest waited on Cilium's
  "range is full"). Nothing stopped a Succeeded/Failed Pod's sandbox until the Pod object was
  deleted, and the stormpump runtime ran CNI DEL only at sandbox removal. The pass that makes a
  Pod Succeeded or Failed now stops its sandbox: CNI DEL and the netns holder released, the
  container records, status and logs kept until deletion. A failed DEL is retried.

## 2026-10-02

- **fix:** Every pod start took two attempts (#134, pvetest1 on 11.71: `attempts=2` on all five
  pods). `prepare_images` spawned the image resolution and read its result in the same call,
  before the task had run, so the first attempt always returned "waiting for image", wrote a
  `ContainerCreating` status to the apiserver, and a second attempt started the pod, for a
  golden that resolves in 0.1 ms. A start now waits up to 100 ms for an image it has just
  asked for; a longer pull still yields the worker and wakes the pod when it completes.
- **perf:** The ordinary lifecycle Events of a start (`Pulling`, `Pulled`, `Created`,
  `Started`, `StartTiming`) are queued and written in order by one background sender instead
  of being awaited: a start waited on three apiserver POSTs per container, between one
  container and the next. Warning Events are still written before the start moves on.

- **feat:** Per-pod start timing (#132). Each pod start is timed from the moment the pod list/watch
  delivers it to the moment the apiserver acknowledges `Running`, across retries: `scheduled`
  (PodScheduled → seen, wall clock), `wait`, `image` (a pull is the registry clone + attach + mount),
  `volumes` (and each volume, the ServiceAccount token as `(serviceaccount)`), `sandbox` (network
  included), `init`, `containers` (and each create+start), `report` (status PUT sent →
  acknowledged), `total`, `attempts`. Published once per start as the pod annotation
  `storm.io/start-timing`, a `StartTiming` Event, the histogram
  `kubelet_pod_start_phase_duration_seconds{phase}` and one INFO log line. A static pod gets the
  log line and histograms only. `kubelet_pod_start_duration_seconds` now counts from the same
  seen moment (the list delivering the pod), not from a worker reaching it.
- **fix:** A node whose filesystem is full no longer fails every new pod (#129). The kubelet
  discarded the errors from creating a pod's emptyDir, configMap, secret, projected and
  ServiceAccount-token directories and resolv.conf, so ENOSPC reached `describe` as "… does not
  exist on this node", and the ENOSPC creating the container log directory was a generic start
  error that marked the pod `Failed` (server3, 11.65: 32 cilium pods in 30 minutes, each deleted
  and recreated by the DaemonSet into the same full disk). All of these are now written before
  the sandbox is created; a write that fails keeps the pod Pending (`ContainerCreating`) with the
  path and errno in a FailedMount Event (a `Failed` Event for an out-of-space log directory), and
  it is retried until it succeeds.
- **fix:** CNI: a plugin exec refused with ETXTBSY ("Text file busy") is retried up to five
  times (40 ms doubling), as libcni does (#128). A binary just written can still be open for
  writing in a process forked before the writer closed it; `del_runs_chain_in_reverse` failed
  that way in sc-build.
- **fix:** A pulled (non-golden) image now starts under the stormpump runtime (#103).
  `create_container` is handed the path `pull_image` returned, `/run/stormpump/images/<volume>`,
  and resolved it as if it named a pallet (`/pallets/<volume>`), so every pulled image, every
  component `/test` image among them, failed at start: "has no root — image … was never pulled".
  That path is now the container's root as given (argv[0] lookup too); goldens resolve as before.
- **fix:** `kubectl logs` on a node service's mirror pod (`kube-system/<asset>-<node>`)
  no longer answers "pod not found on this node" when the service has nothing in its
  stormd log volume (#124). A service that died before stormd wrote anything (stormcluster
  and stormrdp on 11.61), or one not run by stormd (stormblock, registry), is served PID 1's
  record of its last exit: `last_output` from `/run/stormpump/assets.json` (stormpump#51).
  `--previous` falls back to it when stormd kept no `.failed.log`. With nothing recorded,
  the 404/400 names the volume looked in, the last exit and any refused start. (11.61
  itself carries the v0.12.0 kubelet, which predates #72's stormd-volume path.)
- **docs:** Documentation refreshed from the code for changes since
  2026-09-25 (#54, #120, #121). `docs/status.md` is re-audited at fecb331,
  with a table of everything since 09-25 (UID workers, #100 unwind, #101 no
  sync tick, #99 bounded calls, #117) and a table of the owner's answered
  decisions #106–#110 with the issue implementing each. Docs that still called
  them open (status, node-volumes, api, README, CLAUDE.md work plan) now give
  the decision and what is left. New limitation rows: #115, #116, #118,
  #119, #122, stormimds#12.
- **docs:** `--registry`/:5100 is sbregistry, not a stormpump image service
  (#120); `/vmInstance` notes that stormimds keeps its own store, which design
  wins is stormimds#12.
- **docs:** `docs/csi.md`: the plugin registry is followed by filesystem
  notifications (no 2 s scan), a failed registration is retried after 1 s (not
  30 s), each registration and `CSINode` write is bounded at 10 s.
- **docs:** README: the VM disk-owner sweep runs on volume/VM watch events, at
  most once a minute; a waiting golden is retried on its waiting deadline;
  registered machines are reconciled whenever the VMI set is read; blanks are
  shipped sealed and only a missing class is minted.
- **docs:** Module comments (#54): `cmd/kubelet` names the runtimes as they
  are (native default, stormpump on stormcos); `storage.rs` describes PID 1
  mounting a claim's device under `/run/stormpump/pvc` and the container
  binding it, not a child-side mount.

## 2026-09-30

- **chore:** Stage golden golden-rustkube-node-e5db6ac32831 at 9c2f738 (#117), release request stormcos#164.
- **fix:** A VM whose golden is still being imported (stormblock refuses the
  clone with `409 … is not sealed`) waits, "waiting for golden <g>
  (importing)", like a golden not yet created, instead of counting failed
  starts with backoff and FailedStart Warnings (#117).

## 2026-09-29

- **chore:** Stage golden golden-rustkube-node-e8bca700a793 at bba7d54 (#99), release request stormcos#164.
- **fix:** Bound every runtime-side request (#99). The stormpump ring's 30 s
  deadline, previously declared and never applied, now runs from enqueue: a
  request past it is answered `Timeout`, and its late completion still frees
  the arena and is undone if it made something. Each CNI plugin exec is limited
  to 60 s, then killed and reaped. Engine calls get a 5 s connect bound and a
  60 s request bound (1 h for a mint; none for the volume watch).
- **docs:** Runtime deadlines in configuration; #99 acceptance status in the
  event-driven design.
- **chore:** Stage golden golden-rustkube-node-2f39a07e3c07 at 4b648f4 (#101), release request stormcos#164.
- **feat:** No global sync tick (#101). Live Pods and VMIs come back only on
  events or their own deadlines: probe `periodSeconds`/`initialDelaySeconds`
  (upstream timing; previously every probe ran every 2 s), CrashLoopBackOff
  end, waiting-start backoff, init-container limit, VM guest-agent poll.
- **feat:** Service mirror on `/run/stormpump` inotify and mirror-pod watch,
  writing only what differs; system claims and the VM disk-owner sweep on
  stormblock's volume watch plus PV/PVC and VM/VMI watches; reclaim on the PV
  watch; CSI sweep on this node's Pod watch; snapshots on take completion (#101).
- **feat:** `kubelet_timed_reconciles_total{worker,cause}` counts deadline and
  polling-fallback work (#101).
- **fix:** CrashLoopBackOff forgiveness is judged at restart, not only when a
  running container happens to be observed (#101).
- **docs:** Configuration, README, node volumes, CSI, metrics and the
  event-driven design updated for #101. Filed stormpump#67 (assets.json is
  rewritten every supervision pass).
- **chore:** Stage golden golden-rustkube-node-2fb5a1e7ab0d at ac738df (#100), release request stormcos#164.
- **feat:** Unwind a failed, panicked or abandoned VM start: a per-UID ledger
  records each tap deposit before it is sent and each volume/spec handle as it
  is registered; stormpump's `DEPOSIT_WITHDRAW` (op 9, stormpump#63) and handle
  releases undo them. The next start waits while a tap is still held, and a
  deletion keeps its name reservation until the tap is withdrawn (#100).
- **fix:** Serialize the deposit→spawn window and every withdraw across VMs:
  deposits are named `tap-<nic>` per engine client, so two concurrent starts
  with the same NIC name could take each other's tap (#100).
- **fix:** Run CNI DEL after a failed ADD before releasing the sandbox; a DEL
  that fails keeps the sandbox and is retried before the next one (#100).
- **fix:** The claim-reclaim endpoint finishes the detach/delete in its own
  task, so a client disconnect no longer drops the claim's reservation while
  stormblock is still working (#100).
- **docs:** README, event-driven design and status updated for the above.

- **docs:** Record main merge 600b58a verification (297 tests passed, one ignored)
  and completion of #114; outstanding turbomode work continues on main.

- **docs:** Record successful full workspace verification of merged turbomode ec39c2a (#114).

- **feat:** Integrate main into turbomode (#114), preserving tap addresses,
  snapshots, failed-list safety, durable VM disks, startup retry policy and
  access credentials within UID reconciliation. Add adapter regression coverage.
- **docs:** Refresh current architecture and merge status; unfinished #100–#102
  work continues on main without a release or golden.

- **docs:** Record the owner-authorized #114 merge plan and two-branch workspace validation.

- **docs:** Reconcile the worker design with implemented adapters and record
  stormpump#63 as the remaining VM cancellation dependency for #100.

- **fix:** Import the JSON macro in the volume-index regression test; the full
  dev workspace build passed but test compilation exposed the missing import.

- **feat:** Index PV/VolumeAttachment changes back to claim users; retain the
  previous index when a collection cannot be read. Guard VM status, migration
  annotations and PV deletion by observed UID; retry panicked UID adapters (#100).

- **fix:** Retain stormpump container/sandbox records on refused cleanup and
  partial volume registrations on failed startup; serialize CSI publication and
  teardown by driver/handle. Require successful runtime recovery before starts (#100).

- **feat:** Prepare images in a separate four-slot pool, share in-flight pulls,
  and wake only image dependents on completion. Claim reclamation now takes an
  exclusive admission reservation against concurrent starts (#100).

- **feat:** Yield init-container and VM shutdown waits between UID passes;
  reuse partial startup state and retry finalizer cleanup with UID guards.
- **test:** Cover staged init resume/delete, deletion during an active operation,
  same-name UID replacement and per-claim mutation exclusion (#100).

- **feat:** Connect Pod/VMI UID adapters to one eight-worker executor with
  recovery barriers, shared claim admission, per-claim mutation exclusion and
  retained partial Pod-start records. Runtime/probe deadlines remain for #101.

- **feat:** Add independent desired-state sources, inverse claim/image/driver
  indexes and recovery admission seeding to the common executor (#100).

- **fix:** Match the QUERY exit helper to the ABI u32 completion field; dev
  compilation of 8ebb8b3 caught the mismatch.

- **fix:** Retain VM records/finalizers on unknown exit or refused disk cleanup;
  acknowledge Pod deletion with the observed UID (#100).

- **docs:** Record #100 restart plan and the decision to defer the main merge.

## Unreleased — turbomode (not yet built or measured)

- Remove the two-second inline template-mint wait; completion notifies Pod
  and VM queues directly. Completion and slow-mint tests await dev validation.

- CSI registration now wakes on filesystem changes and signals Pod workers;
  retry deadlines exist only for pending registration/publication failures.
  Failed directory scans retain registrations. Unbuilt; dev validation pending.

- Watch-driven Pod/VMI work, separate Pod/VM loops, stormpump exit and Linux
  manifest notifications. Preserve live Pods when desired-state reads fail.
- Stable startTime, unchanged-status suppression and revision-guarded status
  writes. Failed terminating-Pod teardown is not acknowledged as complete.
- Paired architecture/measurement plan in docs/event-driven-design.md;
  #99–#102 track remaining indexed workers, local events and real-node tests.


## [Unreleased]

### 2026-11-12
- **docs:** the work plan and session history move from CLAUDE.md to docs/work-plan.md, unchanged. At their old size CLAUDE.md filled the session's context window, so the session compacted over and over.

### 2026-11-10
- **docs:** #233 verified on a node: the `multus` suite passed on pvetest1 (12.74, run 131ea41fe0): two NADs as net1/net2, missing NAD refused, address released on DEL.

### 2026-10-28
- **fix:** one slow root mount no longer fails every container start behind it, and a root is never deleted while PID 1 is still mounting it (#292; server1, X9 SMR HDD, 12.40/12.54, stormcos#626: one `mount(2)` of cilium's root took 30.95 s, three `VolumeRegister`s gave up at 30 s, and the timed-out root was detached and deleted under the mount: `I/O error, dev ublkb90`, cilium back to init 1). The ring client gives each request with a payload its own region of the arena (first fit, 8-byte aligned, freed at its completion whether its caller still waits or gave up) instead of one arena for every payload request; a request with no room waits without holding the others. A device-form `VolumeRegister` waits 180 s (`MOUNT_DEADLINE`), every other op 30 s as before. A root whose mount timed out stays (and stays out of the orphan sweep) until the ring has the late answer and, for a late success, the release that undoes it; then it is deleted. Needs stormpump#181 on the node for the other ops to be answered during a mount.

### 2026-10-21
- **feat:** static pods get mirror pods in the API, as upstream's kubelet publishes them (#258; stormcos#559 moves the control plane to static pods, which `get pods`, the console, stormcentral's checks and its boot log could not see). A static pod is named `<name>-<node>` (was `<name>`; its uid `static-<name>-<node>` is unchanged) and annotated with its manifest's hash; its mirror carries `kubernetes.io/config.mirror`/`config.hash`/`config.source: file` and an ownerReference to the Node, and the kubelet writes its status (phase, containers, restarts, Ready) from the static pod. A deleted mirror is made again, a stale one (the manifest changed) replaced, an orphan (no manifest) deleted, only after a complete read of the manifest directory. A mirror pod is never run as a pod. `pods/log` for `kube-system/etcd-<node>` reaches the static pod.
- **perf:** static pods no longer wait for the kubelet's own client and serving certificates (#291; `credentials=2027–5557 ms` on every first boot of 12.30–12.42, stormcert writing `kubelet.crt` then `kubelet-serving.crt`). A named client pair not written yet (with `--apiserver-ca`, verification on) is given to the apiserver client when it is: until then the client refuses every handshake before a request is sent (`CredentialGate`), so the kubelet is never anonymous (#69), and callers retry as while the apiserver is down. A named serving pair not written yet starts `:10250` when it arrives. Both are taken once the key is the certificate's; still missing after 60 s, the kubelet exits naming them, as before.
- **perf:** at boot, a stormblock call refused with a stale engine token waits for this boot's token instead of handing the 401 back to its caller (#290). Until the engine has accepted a token, a 401 with nothing newer on disk re-reads the token file every 50 ms for up to 3 s and retries as soon as it changes (`stormblock engine token rewritten; waited for it`, with the ms); the caller's own retry was seconds later (0.3–2.8 s per boot on 12.30–12.42). A wait that gives up is said once and not repeated for that token; once a token is accepted, a 401 is answered as before (re-read once, then the admin token for a destructive verb).
- **perf:** a refused container start (`RunContainerError`: the engine refusing a claim's mount at start, ENXIO/EINVAL/404 right after a boot) is retried on the same 0.5 s, 1, 2, 4, 8 s schedule as a refused create before the 10 s – 5 min clock (#289). Under `restartPolicy: Never` a start failure still ends the pod; a container that ran and exited keeps CrashLoopBackOff.
- **fix:** the start-up sweep of dead kubelets' container roots no longer deletes a root this kubelet has just made (#288; pvetest2 12.39 `deleted a container root nothing holds volume=ctr-ct-00000008`, then kube-apiserver's create failed on it, `VolumeRegister: Invalid argument`; pvetest1 12.40 the same for etcd; about half the boots since 12.39, +10–17 s to the apiserver). Container (and sandbox) ids restarted at `ct-00000001` every start, so a static pod's new root had last boot's name, and the sweep took what it knew before a 0.3–2.8 s listing. Ids now carry a mark of the kubelet's start (`ct-<8 hex>-<n>`, root `ctr-ct-<8 hex>-<n>`); the sweep never deletes this start's own roots and reads what the kubelet has after the listing.
- **perf:** a refused container create (`CreateContainerError`) is tried again after 0.5 s, then 1, 2, 4, 8 s, and only then on the 10 s – 5 min start back-off (#287, rustkube#286). On 12.39–12.42 the first create of a control-plane static pod after a boot is often refused at its root (stormpump `VolumeRegister`, stormpump#182; stormblock 404 on the new root's attach) and the next try works: kube-apiserver started 10 s late (`wait=11419ms`). The count is per pod, cleared when it starts; the warning names the next try (`next try in 500 ms`). Containers that started and exited keep their CrashLoopBackOff clock, `RunContainerError` and image pulls their 10 s floor.
- **perf:** a named credential that is not there yet is looked for every 50 ms, not every 500 ms (#262). 12.38's startup lines on pvetest1/2 put the rest of the kubelet's start in `credentials` (2.5–5.6 s), the wait for stormcert to write `kubelet.crt` and then `kubelet-serving.crt`: each wait read its file up to half a second after it was written. The ~1.5 s stall in `flags`/`engine` is the kubelet's binary paging in from its root volume (`cpu 0ms, 16 faults, 16 waits`: every block a major fault, ~90 ms each against ~3.5 ms on a fast start); filed on stormblock.
- **fix:** an init container's exit advances its pod when it happens, not at the pod's next pass (#285; server1 12.37 after a reboot: Cilium's `config` noticed 2 min 38 s late, the agent up 12.5 min after its pod). The exit router reads and records the exits as they arrive (`stormpump: container exited` is logged then), looks for a pod first and asks the VM manager only for a handle no container has, bounded at 1 s (every VMI woken, said, when it is busy): it used to wait on the VM manager's lock for every exit, one at a time. An exit read before `start_container` recorded its handle (a container that ends at once, its exit drained by another pod's status call) is kept (the last 256) and applied when the handle is recorded, instead of being dropped and leaving the container Running here for good (`route_exit`, tested with the VM manager's lock held: a pod's exit is routed at once, an unclaimed one gives up after 1 s). A slow engine is said from the kubelet's side: a stormpump ring call over 1 s (`stormpump took N ms to answer Spawn`) and a stormblock HTTP call over 1 s (`stormblock took N ms to answer POST /api/v1/…`), and routing an exit over 1 s, naming which lookup was busy.
- **feat:** the kubelet's startup line says what each slow step did (#262): a step of 50 ms or more carries its CPU time, major page faults, and voluntary and involuntary context switches (`flags=1577ms(cpu 12ms, 340 faults, 3 waits, 1 preempted)`); `exec` is the time from the process's start to `main`; `flags` is split into `logging`, `flags` and `hello` (the first log line). 12.38's boots on pvetest1/2 lose ~1.2–1.6 s once per start in steps that do almost no work (`flags` 1356–2050 ms, once `engine` 1575 ms); this says whether that is paging in, a preempted vCPU or a blocked write. Static pods' `volumes` is 0.1–9 ms on 12.38 (was 1142 ms).
- **test:** the `csi` suite (#52, master's option A): the kubelet's CSI node side against the test image's own driver (`csi-driver` mode: CSI Identity + Node on `/var/lib/kubelet/plugins/<driver>/csi.sock`, its own registration on `plugins_registry`, NodePublish a bind mount of the volume's directory). It makes a CSIDriver (no attach), the privileged driver pod (Bidirectional `/var/lib/kubelet`) and a pre-bound Retain PV + claim; it checks registration in CSINode, the claim bound, a pod's write through the published mount, NodeUnpublish on delete with the data read back, a kubelet restart (`restart-kubelet` mode, privileged hostPID) kept by a holding pod and its later unpublish, and deregistration. `test/requires.toml` `[csi]`: 900 s, `cluster_write` PVs + CSIDrivers. The test crate gains tonic 0.12 / prost 0.13 (lock from a build VM), denies warnings and is clippy-clean (three old lints in long/medium/short fixed). First run (9deb7dc500, pvetest1) built and pushed the image; the node could not fetch it from forge (stormcos#271).
- **feat:** pod status at the 1.36 API's shape (#275, step 2): `status.observedGeneration` and each condition's `observedGeneration` from the pod's `metadata.generation` (GA in 1.35; none when the object has no generation); each app container's and sidecar's `allocatedResources` (its requests) and `resources` (requests and limits), and the pod's `status.resources` when it has pod-level `spec.resources`. No in-place resize yet, so what is applied is the spec's. Nothing here depends on k8s-openapi or kube: 0.24/v1_32 comes only through rustkube's `apimachinery`, which moves with rustkube#285.
- **docs:** #259 closed: the second probe VM's start on pvetest1 is 107–461 ms on every install since 12.30 (was 3.5–6.7 s on 12.19–12.27); the Dell's VM starts are within their spread since 11.88. The VMI start timing (94cd23c) stays for a recurrence.
- **feat:** fsGroup and supplementalGroups (#171): the pod's fsGroup then supplementalGroups are the container's groups (stormpump `Spec.groups`, also for an exec; CRI `supplemental_groups`), and a claim's filesystem is given to fsGroup before the start (group read-write, setgid directories, symlinks skipped; `fsGroupChangePolicy: OnRootMismatch` checks only the root). A non-root container can now write its claim.
- **docs:** #64's work plan: the medium run waits on stormcos#271 (test machines cannot fetch test images from forge).
- **docs:** #52's work plan: stormcentral#479 is in, but no node can run csi-driver-host-path's plugin (not a pinned image); the owner is asked which driver runs the end-to-end.
- **feat:** the 64Ti, 256Ti and 1Pi size classes are ext4 blanks (#149): stormblock carries mkfs-ext4 v4.1.1 since golden-stormblock-12891c0025b2 (stormblock#289: mkfs.ext4.rs#10's streaming format, #9's inode count; a 1 PiB template formats in 1016 s at 1.6 GiB peak). A filesystem claim past 16Ti mints its class blank like any other instead of waiting with "use volumeMode: Block". The medium suite's ladder has all 15 classes (above a node's room they are refusal checks, #209); its 20Ti filesystem case is a size case.
- **fix:** static pods ask for no ServiceAccount token (#262): marked `kubernetes.io/config.source: file` as upstream marks them, they get no kube-api-access mount. At boot the token request met the apiserver the pod was starting and cost ~1.1 s of refused retries (`volumes=1142ms` on hostPath-only control-plane pods).
- **feat:** the kubelet's startup timed (#262): `Kubelet starting for node … (startup: total=… flags=… cni=… engine=… runtime=… credentials=… kubelet=…)`, a warning when building the engine's HTTP client takes over 100 ms, and `first static pod <ns>/<name> running N ms after the kubelet started` once.
- **feat:** `kubectl exec` and `kubectl attach` on stormpump (#56): `/exec` and `/attach` over SPDY (`v4.channel.k8s.io`, v3, v2, `channel.k8s.io`) and WebSocket (`v5.channel.k8s.io`, `v4`), with terminals and resizes, the exit code as v4/v5's `NonZeroExitCode` Status. The process runs inside the container through stormpump#103's exec op (its namespaces, root, cgroup; the container's env, cwd, user, capabilities), stdio from deposited pipes or a pty; its exit goes to its session only (`RingClient::wait_exit`). Exec probes work (`exec_sync`, output kept to 1 MiB per stream, stopped past `timeoutSeconds`). Attach: a `stdin: true` container gets a stdin pipe at fd 0; attach follows its log.
- **fix:** a `tty: true` container no longer takes the engine's `tty`, which is the node's console (one per node): it gets a kubelet pty on 0–2, whose output the kubelet writes to the container's log and to attachers (#56).
- **perf:** a claim's lookup (#95): the PV and the engine's volume list read once each and together (were the PV twice and the list up to three times, in a row: 10.6 s on the Dell under I/O stress, 12.37); the StorageClass read while the capacity lock is waited for; capacity's slabs and volumes together. New `claim/<volume>/room` step (policy + capacity, inside `lookup`) in `storm.io/start-timing` and the `claim/room` histogram.
- **feat:** pod capabilities on stormpump (#118): `Spec.caps` = the standard 14 − drop + add (privileged: every capability), `no_new_privs` from `allowPrivilegeEscalation: false` (also forwarded on CRI gRPC); an unknown name fails the create naming it. Pods no longer run with every capability (stormpump's node suite saw `CapEff 000001ffffffffff`). Needs stormpump accd1a3e8e61+ in the release.
- **docs:** #102's work plan: the Dell runs 12.37, but the turbomode run is stormcos_qa's to queue (403 for this token); waits on stormcos_qa#78.

### 2026-10-13
- **docs:** #61's work plan: short passes live; medium/long wait on a pvetest install (stormcos#129).
- **docs:** #102's work plan: the acceptance run is blocked by C2NR0Q2's closed `tests` valve and by no runnable pve VM; owner asked which machine to use.

### 2026-09-29
- **docs:** Recheck #53 and record the unanswered restore decision on #109 as
  its work-plan blocker; preserve existing snapshot verification separately.
- **docs:** Refresh README, build/storage/metrics references and planning docs
  against main 5bb1a38 and history since September 18 (#54). Add complete
  CLI/environment defaults, ports/routes, shipping workflow and an issue-linked
  capability audit; preserve the built-in stormblock PVC description. Separate
  experimental turbomode and unverified live acceptance from main behavior.
- **docs:** Record passing remote build/tests at ad43ee9 and the CLI/route/link audit;
  stage-golden follow-up is blocked by platform fetch authentication (stormcentral#161),
  with the scheduling dependency proposed and awaiting approval.
- **docs:** Track uncovered sidecar/backoff/endpoint-precedence gaps as
  #111/#112/#113; correct no-cni and legacy builder documentation without changing code.

<!-- New unreleased changes go here -->

### 2026-09-29 (a VM's disks outlive its VMI, #75)
- **fix(kubelet):** a VM stop deleted every disk the machine had made, and a
  golden was cloned on every start, so each VirtualMachine restart brought
  the guest back as a fresh image.
  - A golden clone or emptyDisk is found by name (`<ns>.<vmi>-<disk>`) and
    reattached. It is cloned or created only when missing, and a failed
    listing is a failed start.
  - A stop only detaches.
  - Each disk gets a stormblock owner: the VMI's VirtualMachine, or the VMI
    itself without one. A sweep, at most once a minute, deletes disks whose
    owner is gone for good (404, another uid, being deleted), never on an
    unanswered GET.
  - A disk left by an earlier VM of the same name is not reused: the start
    waits for the sweep.
  - `storm.io/retain-disks: "true"` keeps a machine's disks unowned, so they
    are never swept.
  - The seed is namespaced and replaced each start.
- **feat(kubelet):** `EngineClient::put`.

### 2026-09-29 (VirtualMachineSnapshot, #53)
- **feat(kubelet):** a `VirtualMachineSnapshot` of a VM this node runs is
  taken.
  - The node marks it `storm.io/snapshot-node` (rv-guarded) and sets it
    `InProgress`.
  - stormvm freezes, pauses, takes one stormblock group snapshot of every
    volume, then unpauses and thaws.
  - The object gets `Succeeded`/`Failed`, the group id as
    `virtualMachineSnapshotContentName`, `sourceUID`, `indications` and an
    Event. `failureDeadline` is honoured.
  - A take interrupted by a restart is taken again (idempotent by name).
  - Nothing happens until the CRDs are installed (stormcos#170).
  - `VirtualMachineRestore` waits on an owner decision (#53).
- **feat(kubelet):** Events can name any kind of object, not only a Pod.

### 2026-09-29 (the console router knows where stormblock is, #83)
- **fix(kubelet):** stormvm's console router was mounted without
  `Config.stormblock`, so its `snapshot` verb answered 409 "this service was
  not told where stormblock is" on every node. Both mounts now pass the
  kubelet's engine URL (`--stormblock`). The verbs are not yet routed onto
  `:10250` (#94).

### 2026-09-28 (a failed VM start is retried, #76)
- **fix(kubelet):** a VM start that failed was recorded Failed and never tried
  again, so a moment of stormblock being down left the machine dead until it
  was recreated.
  - It is now retried with backoff (10 s doubling to 5 min, and at once on a
    spec change), Pending with the reason and a Warning Event each attempt.
  - It is Failed only when the VirtualMachine's `runStrategy` is `Once` or
    `Manual`.
- **fix(kubelet):** a failed start deletes the golden clone and seed it made.
  It used to only detach them, which would leave two volumes behind per retry.

### 2026-09-28 (accessCredentials, #92)
- **feat(kubelet):** a VMI's `spec.accessCredentials` is honoured.
  - `noCloud` / `configDrive` keys are read from their Secrets into the
    seed's `public-keys` at start.
  - `qemuGuestAgent` keys are set through the agent once it answers, and again
    whenever the Secret changes, without a reboot.
  - `AccessCredentialsSynchronized` is reported in `status.conditions`, merged
    with any others.

### 2026-09-28 (a bridged VM's address from its tap, #91)
- **feat(kubelet):** a VM NIC on a node bridge is watched on its tap from
  before the spawn (stormvm-net `snoop_tap`, stormvm 2be5900). The address the
  guest leases from the segment's DHCP server reaches
  `status.interfaces[].ipAddress` as soon as it is seen. The tap watcher is
  preferred over the guest agent, and the agent over the neighbour table. A
  guest with no agent that the node had never talked to used to report no
  address at all.
- **chore(deps):** stormvm crates 1b0d941 → dc1b7ea. stormpump stays at 30a76d3:
  stormvm-node still builds `stormpump::spec::Mount` without `propagation`.

### 2026-09-28 (stale mirror pods, #87)
- **fix(kubelet):** a node service that PID 1 did not start on this boot kept
  its mirror pod's status from the previous boot (Running, the old
  `startTime`), because the mirror only wrote assets in the table. Such a
  mirror is now marked Pending, with its container waiting `NotStarted` and a
  Warning Event. It is written once and never deleted.

### 2026-09-28 (node service logs, #72)
- **feat(kubelet):** `kubectl logs -n kube-system <asset>-<node>` reads the
  service's stormd log volume: the volume its boot unit mounts at
  `/var/log/stormd`, seen under `/hostroot`. The current run covers every
  process with its rotations, merged in time order. `--previous` is the newest
  failed run. tail, since, timestamps, limit and follow work. It used to answer
  "not found on this node".

### 2026-09-28 (PVC size test, #64)
- **build(test):** `test/build.sh` builds the static test binary on the build
  box, and `test/Containerfile` only copies it into a scratch image. The image
  used to compile inside `podman build` from `rust:1-alpine`, with no cache.

### 2026-09-27 (PVC size test, #64)
- **fix(kubelet):** a claim for a fractional size (`3.5Gi`) did not parse, and
  a claim that does not parse was read as asking for nothing, so it got the
  1 MiB class. Fractions now parse and round up to a whole byte.
- **fix(kubelet):** when the control plane wrote a claim's PV first (with the
  claim's request as its capacity) and the binder bound it, the kubelet left
  both as they were. A 3.5Gi claim on a 4 GiB volume said 3.5Gi for good. The
  existing PV's capacity and CSI source are now brought up to what was
  provisioned, and so is the claim's status capacity.
- **test:** `test/`, the test container per stormcentral's test standard, with
  a medium suite of PVC sizes. It covers every class and arbitrary sizes, each
  bound, sized, written, read, deleted and reclaimed; 2Ti must be refused with
  the reason. Short and long report a skip until #61.

### 2026-09-27 (a pod waiting on its claim, #63)
- **fix(kubelet):** a pod whose volumes were not ready was reported Pending and
  then forgotten. `kubectl logs` said "not found on this node" and the pod had
  no container statuses. It is now recorded as waiting: every container reports
  `waiting: ContainerCreating` with the reason, `/pods` lists it, `logs` answers
  400 "waiting to start", and a `FailedMount` Event is written. After 5 minutes
  the reason says it timed out, and it keeps retrying.
- **fix(kubelet):** minting a size-class blank was one synchronous engine call,
  so a 1 TiB blank's format held the whole sync loop. It now runs in the
  background, one per blank, waited for inline for 2 s. A template that is not
  `ready` is a wait that names its state, not a clone attempt.
- **fix(kubelet):** a container status with no container id leaves out
  `containerID` instead of reporting `containerd://`.

## [v0.13.0] — 2026-09-27

### 2026-09-27 (VM lifecycle, #35)
- **fix(vm):** a failed VirtualMachineInstance list (an apiserver that did not
  answer, or an error status) was read as "no machines here". Every VM on the
  node was stopped and its root deleted. The pass is now skipped.
- **fix(vm):** a VMI being deleted (`deletionTimestamp`) was still treated as
  wanted, and its machine kept running. It is now stopped. While a machine
  runs, its VMI holds the finalizer `storm.io/vm`, which comes off once the
  machine is stopped, so the delete completes only after the VM is gone.
- **fix(vm):** a VM outlives a kubelet restart, but its handle lived only in
  memory. A restarted kubelet could not stop it, and deleting the VMI left the
  hypervisor running (test2 on C2NR0Q2). The registration
  (`/run/stormvm/<ns>/<name>/vm.json`) now records the workload handle and the
  disks. Each sync adopts a registered machine that its VMI still wants, and
  stops one that nothing wants.
- **fix(vm):** a machine with no recorded handle (started by an older kubelet)
  whose VMI is gone is stopped through its control socket: ACPI, a 30 s
  grace, then `quit`.
- **fix(vm):** a stopped machine's workload handle is released in the engine
  (its pidfd and cgroup), as an ended one's already was.

### 2026-09-27 (node volumes as PV + PVC sets, #59)
- **feat(kubelet):** every `<component>-data`, `-state` and `-logs` volume on
  the node is a PV and its bound PVC in `kube-system`, labelled
  `storm.io/volume-kind` (`data`, `state`, `logs`) and `storm.io/component`.
  The `-logs` volumes were not represented at all.
- **feat(kubelet):** the pair reads like a dynamically provisioned claim: the
  PV's `claimRef` carries the claim's uid, `csi.fsType` and `volumeAttributes`
  (golden, fs uuid), and health, access and role annotations. The PVC carries
  `bind-completed`, `bound-by-controller`, `storage-provisioner` and
  `selected-node`.
- **feat(kubelet):** a reconciler, not create-once. Every 30 s a missing
  object is made again, a grown volume grows its objects (a request never
  shrinks), and labels, annotations and the claim's uid are kept current.
  Nothing is written when nothing changed. Only objects annotated with this
  node are touched.
- **feat(kubelet):** a volume that goes away has its claim deleted, so the
  binder marks its PV Released. The PV is never deleted (Retain).
- **feat(kubelet):** the built-in driver's claims (`bind_claim`) use the same
  builder: the PV names the claim's uid and carries fsType and attributes, and
  the claim gets the same binding annotations.

### 2026-09-27 (stormpump limits and stats, #57)
- **feat(stormpump):** a container's resource limits reach the engine.
  `limits.memory` becomes `memory.max`, with `memory.swap.max = 0` as
  upstream gives a limited container with swap off. `limits.cpu` becomes
  `cpu.max`. A declared limit is applied or the spawn is refused by
  stormpump, so a limit is never silently dropped again. The CPU *request*
  is not mapped to `cpu.weight` yet (open on #57).
- **feat(stormpump):** container stats from the engine's `QUERY`: CPU and
  memory for `/metrics/cadvisor` and `/stats/summary`. Memory is
  `memory.current`, which includes page cache.
- **fix(stormpump):** the ring client gives the shared arena to one request at
  a time. Every payload was written at offset 0 while other requests could
  still be in flight. A request can also have its region read back after it
  completes.

### 2026-09-27 (metrics, #36)
- **feat(kubelet):** `/metrics` under upstream's names, through the Prometheus
  recorder rustkube's components use. It carries `kubelet_running_pods`,
  `kubelet_running_containers{container_state}` (it had no label),
  `kubelet_pod_start_duration_seconds` and
  `kubelet_pleg_relist_duration_seconds` (histograms, upstream's buckets),
  the `process_*` family (apimachinery's collector) and
  `kubernetes_build_info` with the kubelet's own version.
- **feat(kubelet):** `/metrics/cadvisor` adds `container_fs_usage_bytes` (CRI
  writable layer) and `container_network_{receive,transmit}_bytes_total`
  (per pod, per interface). Every series is labelled
  `{container,id,namespace,pod}`. A stat the runtime did not report is no
  series, where it used to be 0, and `/stats/summary` leaves it out the same
  way.
- **feat(stormpump):** pod network counters, read from the sandbox holder's
  `/proc/<pid>/net/dev`.
- **docs:** `docs/metrics.md`.

### 2026-09-27
- **docs(build):** a release golden is a stage golden
  (`stormcentral component stage rustkube-node`), not `component build` or
  `scripts/build-golden.sh`. Those make bin-only goldens, and 11.49 shipped
  one and the kubelet could not start.

## [v0.12.0] — 2026-09-27

### 2026-09-27 (VM disks, #73, #74)
- **feat(vm):** `emptyDisk` volumes (stormvm's `DiskSource::Empty`, #73). The
  VM's `<ns>.<vm>-<disk>` volume is found by name, or created blank with the
  disk's capacity, the engine's default redundancy and the `storm.io/vm`
  label. An existing one is reused, and it is owned by the VM, so until #75
  a stop deletes it like the VM's other disks.
  An engine that cannot list volumes fails the start rather than making a
  second blank.
- **fix(vm):** a `persistentVolumeClaim` disk is resolved as a claim
  (stormvm's `DiskSource::Claim`, #74). It used to reach stormblock as a
  volume id and fail with "invalid UUID". The pod manager resolves and
  attaches it exactly as for a pod. The VM waits while the claim is unbound,
  of another class, or used by a pod on this node, and deleting the VM keeps
  the claim's volume.
- **fix(vm):** which disks a VM owns (and deletes) is an explicit list:
  golden clones, the cloud-init seed, and empty disks.
- **chore(deps):** stormvm 1b0d941 (v0.10.0), with stormpump 30a76d3 and
  stormcast 801f822, as `cargo update -p stormvm-spec` resolved them.

## [v0.11.0] — 2026-09-27

### 2026-09-27 (engine token, #66, stormcos#104)
- **fix(kubelet):** every call to the node's stormblock engine carries the
  engine's token (`Authorization: Bearer`). stormblock 17 refuses its API
  without one, so claims, VM disks and image pulls stopped attaching. The pod
  manager sent the apiserver's token, and system_claims, the VM manager and
  the stormpump image service sent none. They now share one `EngineClient`
  (`engine.rs`) built from `--stormblock` and the token lookup stormblock's
  CLI uses: `$STORMBLOCK_API_TOKEN`, then `$STORMBLOCK_TOKEN_FILE` (default
  `/run/stormblock/engine/api_token`), then `/etc/stormblock/api_token`, then
  `/var/lib/stormblock/api_token`. While no token is found it is looked for on
  every call, because the engine mints it at start and the kubelet may be
  first. After a 401 it is read again and the call retried once.
- **fix(build):** `scripts/build-golden.sh` sends the engine's token, found the
  same way, on curl's stdin rather than its command line.
- **BREAKING (library):** `Kubelet::with_engine` takes only the ring (the engine
  is `KubeletConfig::engine`). `VmManager::with_storage` and
  `StormpumpImages::with_storage` take an `EngineClient`, and so does
  `system_claims::mirror`.

## [v0.10.0] — 2026-09-26

### 2026-09-26 (golden build, #58)
- **fix(build):** rustkube's `apimachinery` is a git dependency pinned by
  `rev` (rustkube v0.15.2, e7f4fdb), not `path = "../rustkube/..."`. The
  golden build fetches this repository alone and runs `--locked`, and it
  could not load the workspace without the sibling. `Cargo.lock` records the
  commit, so a rustkube bump is an explicit change here.
- **chore(build):** `scripts/sc-build.sh` and `.deps/` are gone. They cloned
  rustkube into sc-build's scratch tree, and plain `sc-build` now works.

### 2026-09-24 (external CSI drivers, #52)
- **feat(csi):** `csi.rs` is a real CSI node client: gRPC over the driver's
  Unix socket, from the vendored CSI v1.9.0 proto. It was a stub that logged
  each call and created the directories, and it never reached a driver.
- **feat(csi):** driver registration. Registrar sockets in
  `/var/lib/kubelet/plugins_registry` are found (GetInfo), the driver is
  asked about the node (NodeGetInfo, NodeGetCapabilities), and `CSINode`
  lists exactly the registered drivers with their node IDs and topology
  keys. Topology becomes node labels, and the registrar is told the outcome.
  A removed socket deregisters its driver.
- **feat(csi):** a claim bound to another driver's PV mounts. The kubelet
  waits for its VolumeAttachment when the CSIDriver requires attach, stages
  to upstream's `globalmount`, publishes to the pod's `kubernetes.io~csi`
  directory, and has the engine bind that directory. It unpublishes when the
  pod goes, and unstages when the last pod on the node lets go. Records
  (`vol_data.json`) are written before any driver call, and a 30 s sweep
  undoes what a restart or a failed start left behind.
- **feat(csi):** inline `csi:` volumes, for drivers that allow `Ephemeral`.
  Generic `ephemeral:` volumes resolve to their `<pod>-<volume>` claim and
  wait for it, with a reason (rustkube#94: nothing creates it yet).
- **fix(csi):** a published volume is given to a pod only when it is a mount
  point in PID 1's mountinfo. A driver's mount that stayed in its own
  namespace would otherwise hand the pod an empty directory. That is the
  state until the engine does Bidirectional propagation (stormpump#35).
- **fix(kubelet):** Bidirectional mount propagation is for privileged
  containers only, as upstream rules. An unprivileged container is mounted
  Private, with a warning.
- **fix(kubelet):** CSI volumes are not SELinux-relabelled.
- **build:** `scripts/sc-build.sh` builds on the build box without a sibling
  rustkube checkout, by cloning it inside the scratch tree.
- **docs:** `docs/csi.md`, including the mount-propagation decision.

### 2026-09-24
- **fix(runtime):** a container's volume registrations (root, logs, mounts) are
  released when it is removed. They never were, so a claim's device mount
  outlived its pods, the claim was detached and deleted under the live
  filesystem, and every `sync` on the node hung on the recoverable ublk device.
  The last release now unmounts (stormpump 23aaab7), and stormblock refuses a
  detach while mounted (0718bd1).
- **fix(runtime):** a volume release answered EBUSY (a mount still in use) is
  retried every 2 s for a minute in the background, not dropped.

### 2026-09-23 (PVCs)
- **fix(storage):** claims find the blanks the image ships. The kubelet looked
  for `pvc-1M`; the image and sbregistry name them `pvc-ext4j-<MiB>m`. Minting
  read a field stormblock does not return. So every claim fell back to a
  scratch directory that does not survive the pod. Templates are now found,
  minted and cloned through `/api/v1/fstemplates`, whose clone gives each
  claim its own filesystem UUID.
- **feat(storage):** the size ladder runs to 1 TiB in x4 steps (1M … 1T). It
  stopped at 1 GiB, so an ordinary application asking for 20Gi was refused.
- **feat(storage):** a claim with `dataSource`/`dataSourceRef` is a CoW clone
  of it: another claim (across namespaces with `dataSourceRef.namespace`), or
  a golden (`apiGroup: storm.io, kind: Golden`). Cloning data volumes is the
  built-in storage class.
- **fix(storage):** the PV a node publishes is named `pvc-<ns>-<claim>`, the
  contract with the control plane, not `pvc-pvc-<ns>-<claim>`, which gave
  every claim two PVs. It carries node affinity.
- **feat(storage):** a claim bound to a stormblock PV mounts that PV's volume.
- **feat(storage):** the node's own data containers (`*-data`, `*-state`) are
  listed as bound PVCs in `kube-system`, beside the services' own pods, with PVs `storm-<volume>` (reclaim
  Retain) and their golden as `dataSourceRef` (#49). They can be cloned; a pod
  mounting one directly is refused, because the service has it mounted.
- **feat(storage):** the node reclaims its own released claims. A stormblock PV
  pinned here that the binder has moved to Released with policy Delete has its
  clone deleted (refused while a pod here still has it) and then the PV. They
  sat Released for ever before (rustkube#71). System volumes are Retain.
- **fix(storage):** a claim's block device is mounted by the engine at
  registration (`/run/stormpump/pvc/<dev>`) and bound into the container, the
  same path an image pull takes. Registering the device node itself as a
  directory to bind failed every claim with `ENOTDIR (attaching mounts)`.
- **fix(storage):** blanks minted on demand ask stormblock for `role: data`, so
  claims live in the half no install formats.
- **fix(storage):** cloning a claim flushes first (`sync(2)`). The clone is a
  block snapshot, and a file written a moment before was still in the page
  cache and missing from the clone; verified on the R230.
- **fix(storage):** a claim that cannot be provisioned makes the pod wait
  (`VolumeNotReady`, retried every sync, reason in `describe`) instead of
  starting it on a scratch directory whose data would not persist. Only
  `emptyDir` is scratch now; any other unsupported volume type waits with a
  message naming it.

### 2026-09-20
- **feat(build):** `scripts/build-golden.sh` — what this repository ships is a
  golden, not a package. It builds the static musl binaries, asks the forge for
  a volume, attaches it over NVMe/TCP, makes a read-only filesystem on it,
  copies the binaries in with `install`, and seals it. No tar and no image
  file: a golden **is** a filesystem, and the forge can hand the build box the
  namespace it will live in, so it is written where it belongs with ordinary
  `cp` rather than serialised into an archive and read back out. The result is
  a named, sealed volume with a content digest, which a release composes over
  by mapping rather than copying.
- **docs:** `docs/BUILD.md` — the new build, and why. Includes why the rpm and
  deb are the wrong shape for a node that installs nothing, and why they could
  never have worked anyway: `build-packages.sh` runs `cargo build --release`
  without `--target`, so it packages glibc binaries a node cannot exec.
- **feat(build):** the golden records what produced it —
  `rustkube-node@<commit> kubelet:<digest> kube-proxy:<digest>` — at
  `/etc/rustkube-node.provenance`, with `+dirty` when the tree is not clean. A
  digest says the bytes are these bytes; it does not say what made them, and
  that is the question asked when something is wrong.

### 2026-09-20
- **fix(test-cluster):** stop keeping a second, wrong copy of the fixture's
  artifact pins in `config.sh` (#27). `terragrunt.hcl` is what cloud-init
  templates from, so it is the only thing that decides what a VM installs;
  the copy in `config.sh` was documentation of that and had drifted to name
  rustkube-node v0.1.0 and rustkube v0.7.1 while the rig actually installed
  v0.2.3 and v0.7.33. Nothing read it, so nothing caught it, and anyone
  reading it to find out what the fixture runs — which is the first thing
  #27 asks — was told the wrong answer.

## [v0.9.0] — 2026-09-20

### 2026-09-20
- **feat(kubelet):** mount stormvm's console router instead of splicing to a
  second process (#43). `/vmConsole/{ns}/{name}/{door}` is now answered by
  `stormvm-console`'s own `axum::Router`, running in this process. There is
  no standalone node — every node runs rustkube, so every node with a VM on
  it already has a kubelet, and a long-lived daemon whose only job was to
  serve consoles was one that never needed to exist. What goes with it: a TCP
  connect per session, ~200 lines that re-implemented an HTTP client by hand
  (parsing a response head, carrying the bytes that arrived after it), the
  `STORMVM_CONSOLE_ADDR` escape hatch, and stormvm's weaker
  "loopback, or a token" auth rule — the doors inherit this server's TLS and
  TokenReview-validated bearer auth instead. Closes stormcos#39 and makes
  rustkube-node#38 non-load-bearing.
- **BREAKING:** `pkg/kubelet` is on **axum 0.8**, matching stormvm-console
  and the apiserver — a 0.8 `Router` cannot nest in a 0.7 one, which is why
  the console was reached over a socket in the first place. All route
  patterns move from `:param` to `{param}`; the two spellings were previously
  a standing source of 404s that read as "no such pod" rather than "no such
  route". `axum-server` 0.7 serves an 0.8 router unchanged. `hyper` stays a
  direct dependency for `hyper::upgrade::OnUpgrade`.
- **fix(kubelet):** three things the mounted console needs that its own
  listener used to provide, each a runtime failure no type catches. The
  request is rebuilt rather than re-addressed, because axum keeps a route's
  captured segments in an extension and the inner router appends its own —
  three plus two meant every door saw `Wrong number of path arguments`.
  `ConnectInfo` is injected as loopback, since axum only inserts it for a
  server built with `into_make_service_with_connect_info` and, mounted, the
  caller genuinely is this process on the node. The `Authorization` header is
  stripped: it is the apiserver's token, already spent, and the door checks a
  presented token before it considers loopback, so forwarding it would refuse
  every authenticated console request. The upgrade handle is carried across
  the rebuild, or the WebSocket cannot complete.

## [v0.8.0] — 2026-09-20

### 2026-09-20
- **feat(kubelet):** `DELETE /volumes/{namespace}/{claim}` on `:10250`, so a
  `Delete` reclaim policy stops leaking (#46, filed from rustkube#71). The
  control plane provisions and binds the PV but cannot delete the clone:
  stormblock's management API is loopback, so only the node can reach the
  engine holding the volume. The controller was leaving the PV `Released` and
  emitting `VolumeNotDeleted` on every pass — deliberately, because deleting
  the object without the clone turns a visible leak into an invisible one,
  and the volume name is derived from the claim's, so a later unrelated claim
  of that name in that namespace would adopt the previous tenant's data. Same
  shape as the VM console (rustkube#61): no new auth and no new reachability
  assumption. The name is resolved through `storage::volume_name`, the same
  function that created it. It detaches before deleting, because the attach
  outlives the pod and stormblock refuses to delete a volume it still serves.
  A pod on this node still holding the claim is a `409`, refused rather than
  queued. Absent is `204`, so a retrying controller settles. An engine that
  cannot be reached, or an apiserver that cannot confirm the claim is unused,
  is a `503` — "I could not check" is not "nothing is using it" when the
  answer destroys data, and answering `204` there would delete the PV over a
  volume that is still allocated.
- **feat(kubelet):** enforce `ReadWriteOncePod` at the mount (#42). The
  scheduler filter is what keeps a second pod Pending with a readable reason,
  and it cannot see the two ways around it: a static pod, or one written
  straight onto `spec.nodeName`, never passes a scheduler filter at all. The
  kubelet now refuses the second mount of an RWOP claim while another
  non-terminal pod on this node holds it, as upstream does — a guarantee that
  holds for scheduled pods and quietly does not for unscheduled ones is worse
  than not offering the mode, because a database that asked for exclusivity
  gets a volume that only says it has it. The refusal leaves the pod Pending
  with the holder named, and deliberately does not take the scratch-directory
  fallback: handing a pod an empty directory here would report the guarantee
  as kept. The claim's own pod re-resolving its volumes on restart does not
  count as a second holder, nor does a Succeeded or Failed one.
- **fix(kubelet):** honour *pod-level* `securityContext.seLinuxOptions`, and
  label the sandbox with it (#26). The container-level passthrough landed
  already, with a comment saying the pod-level fallback was applied "via the
  caller" — no caller did: `apply_pod_namespaces` inherited the pod's seccomp
  profile and not its SELinux label, so a pod that set the label once for all
  its containers, rather than on each, got `container_t` and the denials the
  passthrough existed to prevent. The parse is now one shared helper used by
  the container, the pod fallback and the sandbox, so the three cannot
  disagree, and the sandbox — which owns the namespaces its containers join —
  carries the pod's label instead of being left at the default type.
- **fix(kubelet):** put the Node object back when it disappears underneath a
  running kubelet (#31). The heartbeat's status PUT 404s once the object is
  gone — an admin `kubectl delete node`, node GC, an etcd restore that rolled
  it back — and the old code logged a warning and retried the identical PUT
  every 10 s forever, so the node stayed absent until someone restarted the
  kubelet. That is not a transient failure with a retry: the object the PUT
  addresses does not exist, and only a POST can bring it back. A 404 is now
  told apart from every other status failure and answered with `register()`,
  as upstream's status manager does; other failures still just retry, and the
  409 path inside registration deliberately does not re-register, so the two
  cannot chase each other.
- **feat(kubelet):** mint a blank filesystem template on first use instead of
  requiring the image to carry one (#45). `storage.rs`'s module doc has always
  said the template is minted the first time a size class is asked for; the
  code looked it up and gave up, and a second doc comment then documented the
  workaround — so two comments in one file contradicted each other and the
  class ladder was capped at whatever the image happened to ship. A claim
  above the largest shipped class was refused outright and adding a class
  meant rebuilding an image. One `mkfs` ever, per class, per node.
- **fix(kubelet):** provision only claims that belong to this node's
  StorageClass (#44). Every PVC a pod mounted became a stormblock clone
  regardless of who else owned it — harmless while this is the only
  provisioner, and silent the moment it is not: a CSI driver binds the claim
  to its own PV while this node clones a second volume and the pod runs on
  that one, leaving a real, allocated volume mounted by nobody and a claim
  that looks healthy pointing at no data. `storageClassName: ""` is an
  explicit opt-out rather than "no opinion", matching the binder's
  `claim_class`, so a static PV is no longer provisioned over.
- **fix(kubelet):** a claim belonging to another provisioner no longer falls
  back to scratch. The fallback's rationale is about storage that is
  *briefly* unreachable; a class mismatch is permanent, so the same path gave
  a pod scratch storage forever. It now waits with the reason in
  `kubectl describe`, which is what upstream does and what can be diagnosed.
- **fix(kubelet):** build against stormvm main again, and stop deriving two of
  a VM's names without its namespace (#41). `Registration::of` takes the
  namespace from the spec now and `console::remove` needs it, which were the
  two compile errors; the two that compiled and were wrong mattered more. The
  run directory is `<RUN_ROOT>/<ns>/<name>`, taken from `MachinePlan::run_dir`
  rather than rebuilt — a second `format!` that disagreed left qemu binding
  sockets into a directory nobody made, with nothing in the failure naming the
  path. And volume names now come from `stormvm_node::start::volume_name`
  (`<ns>.<name>-<disk>`) with the label from `vm.id()`: stormblock's namespace
  is flat and `clone_volume` does not check uniqueness, so `default/web-1` and
  `staging/web-1` both asked for `web-1-root` and `volume_by_name` returned
  whichever the map iterated first.

## [v0.6.0] — 2026-09-09

### Added
- **feat(kubelet):** `GET /vmConsole/{ns}/{name}/{door}` on :10250 — a VM's
  serial or VNC console, spliced through to stormvm on loopback. This is the
  node half of rustkube#61: the apiserver serves
  `subresources.kubevirt.io/v1` so `virtctl console` has something to resolve,
  and it cannot reach stormvm itself, because stormvm is loopback-bound and
  mints its one-attach tokens only from loopback. The kubelet is on the node
  and is already an authenticated hop, so the console takes the route that
  already exists rather than a second auth scheme.
- The hop is transparent: nothing parses a WebSocket frame. The client's
  handshake headers go up verbatim (`Sec-WebSocket-Key` included, so the
  accept value stormvm computes is the one the client checks), stormvm's `101`
  comes back verbatim, and a refusal is passed through with its own status so
  "no such VM" reads as itself. `STORMVM_CONSOLE_ADDR` overrides the default
  `127.0.0.1:9095`.

## [v0.5.0] — 2026-09-09

### Fixed
- **fix(kubelet):** **self-healing** — a `restartPolicy: Always` pod is no
  longer marked `Failed` when a container exits (#25). It stays `Running` with
  the container in `waiting`, which is the contract of `Always`. The old
  behavior stranded pods: the sync loop skips terminated pods, so a
  cilium-agent DaemonSet pod that crashed sat `Failed` for hours and deleting
  it was the only way out.

### Added
- **feat(kubelet):** CrashLoopBackOff — a per-container exponential restart
  backoff, 10s doubling to a 300s cap, reset once a container has stayed up
  for ten minutes (#25). The first restart is still immediate; every recreate
  path is gated (container exit, a record the runtime pruned, and the
  missing-container reconcile), which is the same root as the 889-pod
  cilium-operator runaway that recreated on every 2s sync tick. The reason and
  the remaining wait reach the apiserver, so `kubectl get pod` prints
  `CrashLoopBackOff` rather than `ContainerCreating`.

### Fixed (cont.)
- **fix(kubelet):** the sync loop no longer skips a `Failed` pod whose
  `restartPolicy` is `Always` — such a phase should not exist, and skipping it
  is what turned the mistake into a pod nothing would ever restart. A
  genuinely finished `Never`/`OnFailure` pod is still left alone.

### Changed
- **build:** add `[profile.release]` — opt-level 3, thin LTO, one codegen unit,
  `strip = "debuginfo"` (#30). The workspace had no release profile at all, so
  binaries shipped into the read-only erofs root with Cargo's defaults and full
  debuginfo, and there is no package manager on an immutable node to slim them
  down later. Matches rustkube's profile: the two halves of one control plane
  should not be built to different settings. Measured on the kubelet: 16.6 MiB,
  against 14.0 MiB if the symbol table went too — the 2.6 MiB buys backtraces
  that name functions. LTO and codegen-units are the part likely to matter, not
  the size: kubelet and kube-proxy are on the node's hot path.

## [v0.4.0] — 2026-09-09

### Added
- **feat(kubelet):** a VM the kubelet starts is registered for stormvm's
  console doors — `vm.json` is written into the run directory beside the
  sockets the hypervisor binds, and removed on stop and on every failure path
  after the write (#38). Without it `/api/v1/vms` was empty and every attach
  404'd for machines the kubelet started, though `stormvm start` registered
  its own.

### Fixed
- **fix(kubelet):** NIC naming and the ioctls that make a tap are
  `stormvm-net`'s now, replacing the local `vm_net` module (#39). Two bugs go
  with it: `ifr_ifindex` was read through the `flags` arm of `ifreq` — an
  `int` read as a `short`, correct below 32767 and truncating above it, so a
  node that has churned enough pods enslaves the wrong interface or none, with
  the tap present and no frame reaching the bridge; and the derived tap name
  and **MAC** ignored the namespace, so `default/web-1` and `staging/web-1`
  collided — two guests with one address on a shared segment.

### Breaking
- **BREAKING:** derived MACs change, because the namespace now enters the
  hash. A guest keyed on its old address (a DHCP reservation, an ARP entry)
  sees a new one once.

## [v0.3.0] — 2026-09-09

### Added
- **feat:** kubelet `/containerLogs` honors `follow` — the log so far is sent,
  then whatever is appended to it, until the container leaves this node or the
  client hangs up. `follow` was accepted and ignored, so `kubectl logs -f`
  printed once and stopped (rustkube-node#34).
- **feat:** kubelet `/containerLogs` honors `limitBytes` — a budget spent across
  the initial read and every followed chunk, cut on a character boundary.

### Changed
- **perf:** a followed log streams through a bounded channel instead of being
  read whole into a `String`, so a large or open-ended log does not sit on the
  kubelet's heap.

### 2026-09-20
- **fix:** `initContainerStatuses` is reported (#47). The kubelet ran init
  containers and said nothing about them, so cilium's six appeared in a
  console as six components of unknown health with no way to distinguish
  "ran and succeeded" from "never ran". Each report carries
  `state.terminated` with the exit code, reason and start/finish times.
- **fix:** the `Initialized` condition is computed rather than hardcoded
  `True`. It was True before the init containers ran, while they were
  running, and after one had failed — a pod wedged in init reported
  `Initialized=True` with no containers, which is worse than Unknown because
  it is confidently wrong. It is driven by the declared count, because "none
  reported" and "none declared" are exactly the two cases that must not read
  the same.
- The report is taken at the moment each init container exits, before the
  `remove_container` that follows, and kept in `PodState`: once removed the
  runtime cannot be asked what it did, and `check_pod_status` rebuilds the
  status every cycle, so a report held anywhere else would appear once and
  vanish. A failing init container is now reported rather than only becoming
  an error string — which one failed is the whole answer to why the pod will
  not start.
- **fix:** `startedAt` and `finishedAt` were stamped with `now()` — the instant
  the status was *reported*, not the instant anything happened. Every
  container claimed to have started seconds ago on every poll, so one that had
  been up for an hour was indistinguishable from one that had just been
  restarted; an apiserver running since boot was read as having restarted. The
  CRI status already carried the real times and they were being discarded. A
  terminated container now also reports `startedAt`, which is what makes a
  duration computable. A time the runtime did not give renders as `null`
  rather than 1970, which sorts first and looks like a fact.
- **fix:** the kubelet said `no static pod dir /etc/kubernetes/manifests` on
  every sync forever. Static pods are read once per sync interval, and no
  stormcos node has that directory — `stormpump`'s boot.d units are the
  mechanism — so the line repeated every few seconds on every node. A missing
  directory is a fact about the configuration, not an event: it is now said
  once. A directory that exists but cannot be read is the opposite — that is
  actionable, so it became a warning that keeps repeating.
- **fix:** the event POST checked only for a transport error, so an apiserver
  that accepted the connection and rejected the object — a 422 on a field it
  did not like, a 403, a 404 on a namespace — recorded nothing and said
  nothing. "No events at all" then looks identical to a kubelet that never
  tried, which is the one explanation the logs could not distinguish it from.
  A rejected event is now a warning naming the status and the body.
- **chore:** update the pinned `stormvm-*` git dependencies to `abfaf73`. The
  lock pinned `7307ee4`, so the kubelet was built against a `stormvm-spec`
  three commits old and a fix made in stormvm did not reach a stormcos node —
  the release recorded `rustkube-node@<commit>` accurately while the
  stormvm commit inside it was invisible and stale.
- **fix:** a deleted VM takes its own volumes with it. `release` only
  *detached* them, so every machine's root clone and cloud-init seed outlived
  it for ever — one VM leaves two orphans, and a build fleet creating and
  destroying a hundred a day leaves two hundred that nothing can tell from
  volumes something still needs. Only what the machine created: a
  `volume:<id>` it was handed belongs to whoever made it and is meant to
  outlive it. stormvm's own `delete` already states this rule; the kubelet did
  not implement it.
- **feat(vm):** the kubelet registers each machine with the node's metadata
  service at start, and forgets it at stop. A guest asks `169.254.169.254` who
  it is, and the node running it is the only thing that can answer — it knows
  the VMI, the MAC it generated and the addresses the guest was given.
  Registered by the kubelet rather than by a watch on the apiserver, so a
  guest's identity does not wait on a control plane that may be starting,
  elsewhere or down: a node boots useful alone, and so do its guests.
  Deregistration matters as much — an address is handed to the next guest, and
  a metadata service answering for the previous occupant of an IP is worse
  than one that does not answer.
- **fix:** the kubelet asks for **its own** machines, not the cluster's. It
  listed every VMI cluster-wide every two seconds and filtered locally — on a
  small cluster invisible, at a thousand nodes running a thousand machines
  each it is a million objects fetched five hundred times a second, with the
  apiserver serializing a list each caller throws away 99.9% of. The field
  selector is the one upstream's kubelet uses. The local filter stays: an
  apiserver that does not implement the selector answers with everything
  rather than an error, and silently running every machine in the cluster on
  one node is a worse failure than a slow list.
- **feat:** the kubelet **watches** its machines rather than polling for them.
  A poll asks "what is it now" every two seconds whether or not anything
  changed; a watch is told. That matters most for the case hardest to reason
  about — a machine that moves: with a poll the old node keeps answering for
  it for up to a tick after it is gone and the new one stays silent for up to
  a tick after it arrives. LIST for the current state and its
  `resourceVersion`, WATCH from there, re-LIST on `410 Gone`, reconnect on any
  disconnect. The reconcile loop still runs on its interval, because a watch
  says what changed and reconciliation is what makes the node match it —
  including when nothing changed and something drifted.
- **feat(kubelet):** `nodeInfo.osImage` names the StormCOS release the node
  booted, read from the manifest volume the image carries at
  `/etc/stormcos/release/version`. Nothing surfaced it before: a node could not
  say which release it was running, and finding out meant asking the registry
  which release a boothost synonym pointed at — the build's record of what was
  *published*, not the node's record of what it *booted*, which differ for
  exactly as long as a node has not rebooted. Answered in `nodeInfo` because
  that is where Kubernetes already answers it, so one query returns the
  release, the kernel and the kubelet together and every existing reader gets
  it free. Falls back to naming the runtime outside a stormcos image.
- **fix(kubelet):** `userDataSecretRef` is resolved before the spec reaches
  the engine. A seed may be referenced rather than inlined, because the
  payload is where SSH keys live and a VMI spec is readable by anyone with
  `get` on virtualmachineinstances — but nothing resolved the reference, so a
  machine whose seed was a reference booted with **no cloud-init at all**: no
  key, no user, no hostname, and a guest nobody could log into. `stringData`
  is read as well as `data`, because the apiserver is supposed to fold the
  first into the second and rustkube does not.
- **feat(kubelet):** a machine with no guest agent still reports an address,
  read from the node's neighbour table by MAC. Agentless guests — anything
  mid-install, anything that is not a cloud image — showed no address at all,
  which reads as a machine with no network rather than one nobody has asked.
