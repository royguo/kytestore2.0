# Blob correctness at long-lived offsets and permanent disk loss

**Status** Verified, 2026-11-28. Two current failures were reproduced in the MetaServer and wire fixtures. Verification here refers to the findings. Remediation is pending. [Review and acceptance cases](../discussion/blob-correctness-review.md)

| Finding | Progress | Acceptance |
|---|---|---|
| Read-map absolute EOF | At the 128 GiB boundary the production receiver accepts the valid two-block map. One byte higher it rejects a map containing the same retained span. | A new reader and a refreshing reader accept the same retained data at absolute offsets above 128 GiB. Existing capacity and memory limits still apply. |
| Delete with an unreachable bound disk | Final name removal succeeds in MS. The operation remains pending and reclamation is absent after 60 simulated minutes and an MS restart. It completes on disk return. | Logical deletion and reachable-unit reclamation progress when the disk never returns. An eventual return reclaims the old binding without affecting the new Blob under the same name. |
