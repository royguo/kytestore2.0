# Completing the public Blob SDK

The public SDK supports creation, name lookup, stat, open, append, positioned reads, close and name management. The name-management batch includes ListBlobNames, HardLinkBlob, RenameBlob, UnlinkBlob and DeleteBlob. The tests cover dropped replies, concurrent claims, maximum-length paged names, writer fencing and reuse of a name while the old Blob awaits cleanup. [Public contract](../publish/sdk.md) · [SDK and cluster chaos](../../tests/README.md#independent-chaos-suites)

Three public methods still return `Unsupported` for valid requests. MS already has service handlers for them.

| Order | API | Work and acceptance gate |
|---|---|---|
| 1 | FTruncateBlob | Return the actual first valid offset. Keep the target group and its predecessor. A request beyond the active tail's check-in needs verifiable writer progress or a durable decision. The real adapter currently returns Unavailable for that inspection. Check exact group boundaries, fresh reads and the original absolute EOF. |
| 2 | BlobHandle::Sync | Serialize a durability barrier with preceding appends on the handle. Send confirmed writer progress to MS, wait for the durable prefix, return synced_end and resume on the correct group. Test missing unit receipts, writer expiry and an append after a successful barrier. |
| 3 | TruncateBlob | Fence a live writer, settle its tail, publish the retained extent and retire its suffix. Test a cut through a replica or UAW tail, the full-stripe rule for aligned EC, delayed writes from the old epoch and the next append at the adopted end. |

For outstanding metadata decisions, keep the operation ID inside the SDK. Reuse it across RS/MS rediscovery, bounded retries and polling. An accepted pending decision needs a terminal result before the SDK reports success. Each completed slice should pass the SDK suite with a dropped reply and the real cluster suite with a fresh client and a restarted coordinator. [Decision contracts](../../include/kyte/meta/service.h) · [Chaos suites](../../tests/README.md#independent-chaos-suites)
