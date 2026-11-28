# Alibaba Cloud regression environment

**Status** Proposed, 2026-11-28. Use a temporary multi-host ECS stack, native KyteStore services, an independent load generator and GitHub Actions orchestration. [Deployment design](../discussion/alibaba-cloud-performance-lab.md)

| Progress | Evidence or decision |
|---|---|
| Feasibility review | Verify a small on-demand ECS profile first. ROS owns the run's resources. RAM OIDC and Cloud Assistant support the control path. Existing SDK probes accept an RS address. The chaos fixture needs remote host control. |
| First live run pending | Select the lab account, region, x86-64 profile and spending limit. Validate successful and cancelled cleanup, then compare the same SHA on fresh stacks to measure the noise floor. |

Promote this to a scheduled comparison after the cloud smoke verifies exact offsets and bytes, all tagged resources are reclaimed, and same-build variation is recorded. Preserve the initial results by code revision in the relevant benchmark topics.
