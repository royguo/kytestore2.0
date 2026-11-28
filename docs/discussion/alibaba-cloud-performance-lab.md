# Alibaba Cloud performance lab

The first deployment should use a disposable Alibaba Cloud ECS stack. Run KyteStore services with systemd and use Docker Compose for the local development profile when convenient. Provision the cloud hosts with a parameterized Resource Orchestration Service (ROS) stack. Terraform with remote state is an equivalent choice for an organization that already manages test infrastructure with it. GitHub Actions starts the run, and an ECS load generator in the test VPC performs the tests. [ECS with ROS](https://www.alibabacloud.com/help/en/ecs/developer-reference/ros) · [ECS with Terraform](https://www.alibabacloud.com/help/en/ecs/developer-reference/terraform/)

| Deployment | Where it fits | Consequence for KyteStore measurements |
|---|---|---|
| ECS and systemd | First multi-host performance and recovery baseline | One CS per disk, explicit CPU affinity, native TCP, and direct access to the host filesystem for SPDK AIO images. ROS owns the machine lifecycle. |
| ECS and Docker Compose | Local demos or a uniform way to run a role on one ECS instance | Compose can package services and use host-mounted volumes. A separate controller still owns cross-host deployment. Use host networking and host-mounted data directories if comparing with systemd. [Docker Compose production deployment](https://docs.docker.com/compose/how-tos/production/) |
| ACK managed Kubernetes | A profile for pod lifecycle, scheduling and deployment parity | Use stable node/disk identity, local volumes with node affinity for local NVMe, and explicit CPU and network settings. Capture CNI, storage class and rescheduling settings with results. ACK cluster and add-on provisioning add time and associated resources. [ACK billing](https://www.alibabacloud.com/help/en/ack/ack-managed-and-ack-dedicated/product-overview/resource-billing) · [Kubernetes local volumes](https://kubernetes.io/docs/concepts/storage/volumes/#local) |

## Hardware profiles

| Profile | Initial topology | Workloads |
|---|---|---|
| Multi-host smoke | Three CS hosts and an optional spare, one control host and a separate load generator | Replica3 Create, Append, Sync, Close and read-back. Add a spare for relocation. |
| Performance | Start with 14 CS hosts for 8+3 EC_UAW, plus a spare when measuring replacement. Run two MS processes, one RS and one MySQL 8.4 primary on reserved resources, with a separate load generator. Add a second RS for RS failover tests. | Replica, EC_AW and EC_UAW. The 8+3 UAW layout places eight data, three parity and three redo units on distinct nodes. One host can run multiple CS processes on distinct disks for a density test. It still counts as one placement node. |
| Failure-domain validation | Spread hosts using an ECS deployment set where the selected family supports it. Use multiple zones for a separate resilience profile. | Transient disk or host loss, an unreachable unit during writer takeover, and controlled MySQL role changes. Record zone and failure-domain placement with results. [ECS deployment sets](https://www.alibabacloud.com/help/en/ecs/user-guide/overview-43) |

Pin the x86-64 instance family, availability zone, image ID, filesystem, disk type and disk size per performance profile. Start the software-overhead measurements on an ECS family with local NVMe. Use SPDK AIO with a direct-I/O data image on a filesystem mounted on the local NVMe, following the current CS data/meta directory model. Keep the managed ESSD profile separate, including PL, capacity, and per-VM network and storage limits. An ESSD presented to the guest over NVMe has a different latency and capacity envelope from a local SSD. Run fio on a disposable file on the same filesystem and report its queue depth, preconditioning and sync policy. Use on-demand capacity for repeatability. Treat interruptible instances as a separate fault test. [ECS local SSD families](https://www.alibabacloud.com/help/en/ecs/user-guide/instance-families-with-local-ssds) · [ESSD levels](https://www.alibabacloud.com/help/en/ecs/user-guide/essds) · [Current CS configuration](../publish/build.md)

## Run lifecycle

```mermaid
sequenceDiagram
    participant CI as GitHub Actions
    participant ROS as Alibaba Cloud ROS and ECS
    participant Host as Private ECS hosts
    participant Load as ECS load generator
    participant OSS as Private OSS result bucket
    CI->>CI: Resolve baseline and candidate SHAs and build immutable bundles
    CI->>ROS: Use short-lived RAM credentials to create a tagged stack with an expiry
    ROS->>Host: Boot the pinned image and attach the test disks
    CI->>Host: Start versioned bootstrap through ECS Cloud Assistant
    Host-->>Load: Report RS, MS and registered disk membership
    Load->>Load: Check topology, verify read-back and alternate timed measurements
    Load->>OSS: Upload the manifest, trial data and checksums
    OSS-->>CI: Return the run results
    alt Workflow reaches cleanup
        CI->>ROS: Delete the stack and confirm resource release
    else Workflow is cancelled or loses connectivity
        ROS->>Host: ECS auto-releases expiring instances
        Note over ROS,Host: Independent cloud-side cleanup checks for residual resources
    end
```

Use a dedicated test account or resource group and an isolated VPC. Each stack has a run ID, owner, approved profile and expiry. Reuse the private VPC, image and artifact bucket across runs. The CI runner calls cloud APIs. Its benchmark client runs inside the VPC. Cloud Assistant can bootstrap instances with private addresses when its agent and the regional cloud endpoints are reachable. Prebake the runtime dependencies and pull a SHA-256-verified bundle from a private OSS path. Advertise private service addresses and restrict inbound service access to the test security groups. At startup, verify that the selected mount is a newly allocated test volume before formatting. Wait for RS to list all expected disks and record the node/disk mapping before measuring. [Cloud Assistant RunCommand](https://www.alibabacloud.com/help/en/ecs/developer-reference/api-ecs-2014-05-26-runcommand) · [Disk registration](../publish/rootserver.md#how-a-disk-joins-the-cluster)

Set a quota for ECS count, permitted shapes and maximum duration, a concurrency group per lab, and a cost estimate for the selected zone and disk profile. Make create and release idempotent by recording the stack ID and labeling resources by run ID. Use an ECS auto-release time in addition to cleanup in an `always()` job. Configure attached test data disks for release with their instances where supported. An independent cloud-side job checks expiry tags and removes leftover stacks, disks and network resources. Its permission covers only the lab. Verify cleanup by listing the run's remaining resources. This also handles cancellations and partial provisioning. [ROS ECS instance groups](https://www.alibabacloud.com/help/en/ros/developer-reference/aliyun-ecs-instancegroup) · [ECS instance release](https://www.alibabacloud.com/help/en/ecs/developer-reference/api-ecs-2014-05-26-modifyinstanceautoreleasetime)

## GitHub Actions and comparisons

Keep a separate `cloud-performance` workflow alongside ordinary [CI](../../.github/workflows/ci.yml). Start with `workflow_dispatch` restricted to reviewed revisions and approved profiles. Add `schedule` on the default branch once the lab can repeatedly create, validate, report and release itself. Fork PRs use the ordinary workflow. GitHub OIDC exchanges a job token for a temporary Alibaba Cloud RAM role. Bind issuer, audience and subject to this repository and its protected deployment environment. The deployment job alone needs `id-token: write`. Pin its actions by commit. Use a separate instance role to read input bundles and upload results to the run prefix. [GitHub OIDC integration](https://docs.github.com/en/actions/how-tos/secure-your-work/security-harden-deployments/oidc-in-cloud-providers) · [Alibaba Cloud RAM OIDC](https://www.alibabacloud.com/help/en/ram/overview-of-oidc-based-sso) · [Alibaba Cloud credentials action](https://github.com/aliyun/configure-aliyun-credentials-action) · [GitHub schedule behavior](https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows#schedule)

1. Build Release artifacts for both SHAs with the same Clang/libc++, Photon, SPDK, ISA-L, MySQL client and build flags. Run both variants on the same hosts with fresh compatible schemas, data and identity directories. Keep the image, CPU affinity, disk model, workload seed and load-generator topology fixed.
2. Check application offsets and verify bytes from a fresh SDK reader before timing. Use the existing RS-address [Append driver](../../tests/benchmarks/blob_append_bench.cc) and [PRead driver](../../tests/benchmarks/blob_read_bench.cc) for the first run. Externalize host control in [cluster chaos](../../tests/chaos/cluster_chaos.py) before using it across ECS hosts. Its current fixture owns loopback processes. Compare 4 KiB single-flight and higher queue depths, 64 KiB sustained I/O, full-stripe Appends, and healthy random reads. Report Sync, group rollover and recovery separately.
3. Alternate baseline and candidate in paired rounds after warm-up. Record individual trials, errors, useful bytes, physical traffic, p50/p99/p99.9, CPU, memory, MySQL latency and disk service time. Include device and network baselines, package hashes, exact flags, region and instance/disk configuration, run time, fault schedule and verification results in a machine-readable manifest.
4. Repeat the same revision against itself across several stacks to establish variation before setting a regression budget. Initially flag regressions for review. Report paired throughput and latency deltas and the number of valid pairs. Raise a performance regression only when the result exceeds both the agreed budget and the measured noise. A verified byte mismatch fails a run immediately. An environment mismatch, quota shortfall or interrupted fixture produces an infrastructure result.
5. Keep manifests and CSVs in private OSS with expiry rules. Keep the summarized verdict and small artifacts in the Actions run. Add representative validated results to one topic page in the [benchmark archive](../benchmarks/README.md). Budget for ECS time, disks, cross-zone traffic, OS images, MySQL and artifact retention. Choose limits after obtaining a quote for the selected region and profiles.

The first implementation needs a versioned profile schema, one ROS template, and four commands for provisioning, bootstrapping, collecting results and releasing the stack. Measure startup and cleanup in the small smoke profile first. Move to the 8+3 profile when a cancelled run, a partial deployment and a completed run all demonstrate cleanup. This is a design based on the public cloud APIs and current repository runners. The first live measurement remains open. [Implementation tracker](../todos/alibaba-cloud-performance-lab.md)
