# Native action dispatch checkpoint

The existing disabled-by-default OSCAR action option installs the native reader
through the normal app factory. A compatible private authority lease, recovered
membership and a published configuration generation are prerequisites for
version 1. The authenticated acquire/renew response must carry
`ordinary_cohort: 2`. Canonical callbacks also require `native_delivery_receipts: 1`.
B2 owns the receipt assertion and must implement durable signed receipt recovery before
advertising it. The current backend omits it. Direct-only graphs use their own
route and store proof. B1/B2 commissioning and operator qualification are pending.

The owner finishes enrollment and physical receiver planning before claiming a
tracked ordinary group, including firing and resolved siblings. The store admits up to 64 full-scope ordinary contacts per
private command using the existing coverage, operation and target rows. Inspection
and admission also fit each complete encoded request into 256 KiB, including
the authority envelope, target names and JSON escaping. Each
operation has its own original token and 30-second permit. The native pipeline
sends the retained group in its original order and settles the original tokens
in bounded chunks. A lost admission reply permits only an indexed lookup of the
original IDs. Entered or unknown coverage holds that member. Direct groups of
tracked members use the cohort marker independently of B2, including a group
with a single tracked member. Untracked direct
members use local entry passes. At provider entry the resident must still have
the exact negative classification, issuing epoch and original pass token.

## Resident recovery and capacity

After the indexed firing and historical membership pages complete, the graph
classifies its current residents in bounded batches. A summary miss publishes
the raw pointer. A possible match installs a hold for itself and its potential
inhibition targets. An indexed source/terminal read and exact current native
variant, lifecycle and managed proof publish the effective view. The inhibitor
indexes possible source matches by rule and equal labels over feasible
severities, including a missing source label. Two-sided and self exclusions
apply. Each rule holds up to 4,096 exact pairs and uses a conservative marker
for excess pairs until their observations clear. Uncertainty carries no
confirmed inhibitor fingerprint. Independent work can proceed while a source
proof is outstanding.

Alerts are memory-only, so after a restart no member is resident for an open
journal episode. Trap, webhook and SMTP receivers stamp each ordinary report
with its own time. An unsigned, unmanaged, non-manual member of the episode's
fingerprint belongs to that firing episode when it starts at or after the
episode start; a resolve belongs to it when it starts at or after the start's
millisecond truncation (the precision read back from the API or History) and
ends no earlier. Its edges project on the episode's own variant, so reports, a
clear and a re-fire queued during boot recovery apply in order. The recovery
worker then replaces the exact provider member with a copy carrying the
journal start, the start a resident merge would have kept, and the exact rules
publish the copy. Dispatch-path classification never replaces a member. An
earlier firing start, a closed episode, signed conversion, managed and manual
sources keep exact identity. Accepted trade-off: a problem that cleared and
re-fired while native was down, with the clear lost, continues the open
episode, so History keeps one record and no second fired action runs. This is
not bounded in wall-clock time. The journal's absent-episode expiry counts only
while native holds a live lease and restarts its clock when OSCAR restarts, so
after an outage of any length a re-fire within the first hour of native uptime
merges into the episode opened before the outage.

Provider mutations synchronously retire the old proof. Graph and epoch checks
fence stale subscribers, blocked lookups and new provider entry. The worker
uses a 256-item dirty queue and an incremental resident cursor on overflow.
An ambiguous floor write holds its own and dependent entries while the original
CAS is reconciled. The selected and ordinary paths reevaluate dependencies after
blocking preparation. The existing entry token remains sufficient for late settlement.

Up to `--oscar.action-max-episodes` (default 65,536) mutable episode
coordinators are resident at once. The default covers 10 alerts/s with
30-minute lifetimes, including resolved alerts awaiting provider GC. A clock
evicts quiescent journaled slots, keeps their live projection and claim witness,
and rehydrates through indexed selectors. An evicted key's lifecycle edges queue
as ordered handoffs, at most one per key, and are never discarded for capacity;
a queued handoff holds its source like an unresolved summary. While the queue is
at `--oscar.action-max-handoffs` (default 65,536), only an enrollment that
absorbs a queued handoff (normally the drain) may evict a resident: other
enrollments fail fast and retry on their existing path,
so new first contacts stay held until saturation or the queue clears. Loss of
intermediate evidence beyond a key's transition limit conservatively holds the
affected source bucket. A missing provider pointer cannot close an unseen
interval. Resident direct passes pin local ownership until conclusive
settlement, including across provider replacement. Detached direct entries use
up to the episode bound of exact keys with a counted hash-bucket hold on
overflow. An ambiguous pre-enrollment contact remains local to the process.


## Ordinary delivery ledger

Each configuration graph keeps an in-memory ledger keyed by aggregation group,
receiver integration and provider fingerprint. A tracked firing member of an
unprepared integration skips its admission only while its episode reference,
severity revision, lifecycle, outgoing labels and non-terminal state equal the
recorded entry and the local deadline has not passed. Deadlines come from this
process's own confirmed full-scope ordinary settle (taken before the settle
request, so never later than OSCAR's `next_eligible`) or from a covered row's
optional `next_eligible`, mapped through the lease clock anchor. Anything else
asks OSCAR as before. Any contact entered on the same OSCAR target key
(ordinary or explicit, any scope or route) drops every entry for that target,
because its confirmation can lower `next_eligible`; a deadline read before such
an invalidation is not recorded. Failed calls back off per member while it is unchanged;
a deferred resolved member holds its group. A lease epoch change or reload
clears the ledger; a lapsed lease decides and records nothing until it renews.
Entries are bounded at 100,000 (tens of MB). There is no management UI: the
ledger is rebuildable memory and OSCAR stays the source of truth. The
`alertmanager_oscar_native_ledger_*` metrics report entries, decisions and
invalidations, and `GET /api/v2/oscar/ledger?fingerprint=<fp>` (read-only,
alongside the other unauthenticated `/api/v2/oscar` reads) returns one alert's
entries. The alerts page is unaffected: a skip removes only the OSCAR call.

## Journal connections and observability

Lease acquire and renew run on their own two-connection client with a fixed
3-second timeout. Admissions, settlements, lookups and recovery share the
delivery pool, sized by `--oscar.action-store-max-conns` (default 16: two
in-flight calls per OSCAR alertmanager API worker at the tested eight workers)
and `--oscar.action-store-timeout` (default 3s, including the pool wait).
Revisit the default when OSCAR sizes dedicated native-action workers.
`alertmanager_oscar_native_calls_total` and `_call_duration_seconds` report
each call by command and outcome; `_pool_wait_seconds` reports connection
waits per pool. `_held_total` counts held members by reason code and state,
`_lease_ready` shows whether delivery may proceed, and `_resident_slots` and
`_handoff_overflow_total` (per-alert transition overflow) and
`_handoff_backpressure_total` (enrollments refused at the hand-off bound) show
episode capacity.

## Firing member identity and entry

The app adapter binds the A3 journal. It plans native routes with immutable
source labels and the effective severity view. A publication updates grouping,
inhibition sources and the local list view. The outgoing member retains its
provider pointer and exact expiry even when the notification copy freezes its
firing status. The group store keys members by the original provider identity.
Projected nflog hashes distinguish two source alerts with identical effective
labels. The firing shortcut checks both the outgoing member and the provider
expiry. A due terminal flush projects the exact closure through the allocated
slot or the indexed resident before claiming the terminal receipt. A managed
raise or update timeout requires the same native variant and managed generation,
plus the promoted owner record proving its event, digest and exact expiry.

The first commissioned signed OSCAR callback enrolls the native identity before producing its proof. Every
tracked firing contact reserves episode and destination coverage. Explicit work
is selected by a durable operation ID. Its pending receiver, integration and
scope are revalidated on claim. Narrow notifier scopes can reach only the
canonical callback. Its signed delivery ID is derived from the original
operation and target. B2 must validate the signed scope, authorize each
downstream notifier and coalesce its individual receipt with ordinary fan-out.

The selected pipeline reads the group's baseline for managed eligibility and
sends only the selected member. It leaves the ordinary group log and clocks
alone. A successful native webhook response confirms transport acceptance.
B2 owns downstream notification and ticket results. An ambiguous response
keeps its entry held. The sender disables redirect following and request-body
replay for an entered webhook. Recovery may consume a still-pending target.
Fresh policy authority for a hold, expiry or successor comes from C3.

The ordinary reader stores a bounded membership summary of the owner's
recovered sources. A positive bit only selects the exact indexed journal
lookup. A missing candidate can obtain a local pass for its exact provider
pointer and live epoch. Source enrollment and direct entry compete under the
same local map guard. An uncertain direct entry retains its local fence. A
never-enrolled contact has no durable pre-entry row after process loss. A replacement owner retains ordinary native failover behavior for contacts made before identity enrollment. A later independently eligible contact can overlap a pre-enrollment contact whose result died with the owner. Cross-owner exclusion starts at durable enrollment.

## Graph and qualification limits

Action transport validation can distinguish a verified canonical private
callback from a direct native receiver. The managed conversion producer retains
its separate commissioning predicate. The dormant adapter handles the 18 registered integration kinds. Selected
dispatch supplies the selected alert and a detached copy of the group's
provider metadata. Slack retains its configured parent update and thread reply
behavior. A guarded first Slack post records an opaque binding for the assigned
channel and parent message in the ordinary provider metadata. An update of that
parent retains the original recipient identity and repeat deadline. A different
parent receives its own binding. Jira searches the existing group issue and applies its normal field
updates and transitions. These configured operations can replace the remote
group's displayed content. The local ordinary member set and repeat clock stay
with the ordinary pipeline.

Prepared destinations include actual template/file addresses and provider
routing fields. For dynamic identities the journal stores a length-delimited
HMAC digest of the integration configuration and length-delimited candidate
fields. The existing private authority transaction stores a stable random
recipient key. A compatible native owner obtains it in its authenticated lease.
Renewal or replacement using rotated authentication keeps the same prepared
target keys, pending and unknown ownership, and repeat deadlines. The original
entry token can settle its original row. Canonical signing retains its separate
callback credential. A direct-only graph requires no callback credential.

The paired native reader and store require recipient-binding protocol version 2
and the updated authority migration. A missing stored namespace version holds
retained work even after import of the exact prior key. For example, current
SNS identities include file headers absent from legacy digests. Resuming a
retained namespace requires independently verified ownership mapping or
reconciliation of its pending, unknown and confirmed coverage. The migration
leaves existing namespaces unmarked. Original entry tokens can settle during
the hold. An incompatible renewal, including a permanent redirect from the private endpoint, immediately fences local entry. A transient
outage leaves only the balance of the existing lease.

For group-dependent recipients the ordinary reader inspects already-tracked
candidates under their current route, variant and lifecycle. It removes
covered/held members, rerenders the remaining group's route labels and address,
and checks the final cohort before its reservation CAS. Each inspection is
indexed and the reader reuses results for an unchanged member and digest
within the same flush. After 16 reductions it holds for another evaluation.
Previously admitted selected targets revalidate independently if a sibling's
recipient file becomes unavailable, including during non-policy permit renewal.
The frozen accepted target set survives renewal. Entry still requires current
eligibility for the individual target. Firing reservations bind the inspected
source, severity revision, lifecycle and outgoing labels. After partial
confirmation, a held resolved sibling stays due across native group cleanup.
While that hold persists, the prior notification log suppresses already
acknowledged direct clears. Reobserving a completed sibling preserves the
group timestamp. A firing sibling can repeat at its recorded native deadline.
When incident.io truncates an incomplete group to an acknowledged firing repeat
and leaves an eligible, unacknowledged member out, the sender defers acknowledged
firing repeats from both tracked and direct sources. It encodes the remaining
members in native order and includes every size omission in `truncatedAlerts`
alongside omissions from `max_alerts`. The ordinary log records newly delivered
members from either source. A replay of an accepted operator intent whose
targets all settled with conclusive no-effect evidence returns the stored
operation and its individual receipts during reconciliation.

On guarded HTTP mutations the native client retains configured authentication,
CA, proxy and pooled connections. A separate HTTP/1 pool gives each active
request exclusive use of its connection. The sender checks admission after
connection acquisition and closes the connection before a rejected write. A
second connection attempt cannot repeat a submitted mutation. HTTP/2 shares
connections between streams, so closing a connection there could interrupt
unrelated requests. Ordinary capability-off requests use their configured
protocol. The native probe of a changed destination holds the original claim
for no-effect reconciliation. Provider accept/drop outcomes remain unknown.

SMTP renders before DATA and checks again before committing the final dot.
Telegram uses an invocation-local bot and preserves native timeouts. Oversized
HTML that would replace all alert content with a generic diagnostic fails
before a tracked write. Ordinary untracked notifications retain the configured
fallback. SNS guards the signed Publish request with a single SDK attempt.
Selected FIFO deduplication uses the logical action and target while preserving
the native message group. Slack, OpsGenie and Jira authorize each distinct write
and retain an earlier possible effect if a later write fails. Jira can resolve
with zero effects when the group has no matching issue. Incident.io records
the exact encoded member prefix. It renders status, common fields, route labels
and metadata from that prefix before terminal reservation. The ordinary group
log retains accepted members, and a pending resolved tail holds dispatcher
cleanup through the next flush. Jira resolved no-send completes the ordinary
group lifecycle while leaving contact coverage untouched. Provider transport acceptance and downstream OSCAR ticket
settlement have distinct receipts.

Tracked ordinary resolution uses private cohort admission or the individual
`reserve-terminal` command after
normal group eligibility, send-resolved filtering and webhook truncation.
The journal derives the operation ID from the retained episode row, variant,
terminal sequence and destination. Claim rechecks current terminal identity,
the exact original source pointer and expiry, routing, suppression and the
lease. A later due flush with identical frozen evidence can renew a terminal
permit after expiry if its durable target has never received an entry token.
This includes a pending target that recovery closed solely for permit expiry.
An entered target keeps its receipt after re-fire. A canonical callback
carries a stable delivery UUID and ordinary lifecycle semantics. An independent
firing action cannot use a terminal claim. The claim does not advance a repeat
or reserve firing coverage.

The paired reader and store derive the same terminal UUIDv5 from the individual
reservation fields. A cohort inspection or admission can find an earlier
individual receipt. Confirmed delivery and a conclusive native provider no-send
complete the terminal member. An unknown or already-entered target stays held.
Immediately before each admission request, the reader rechecks the original
source publication and wire state. A managed clear whose firing wire expired
during another member's preparation stays unclaimed until a fresh flush. After
the last admission response, the reader checks each issued permit again. A
member whose permit expired between responses stays held and the reader settles
its original token after the remaining members' provider attempt. If that
settlement and its lookup fail, the ordinary notification log records accepted
siblings before reporting the hold. A failed provider attempt keeps its
original error and reason.
When a prepared group shrinks during admission, eligible siblings can enter in
their original order if the new rendering retains every admitted member and
matches its frozen recipient. A changed recipient or failed entry fence settles
the original token with no-effect evidence. A token-claimed terminal at that
same recipient remains held for reconciliation. A later flush evaluates a
distinct rendered recipient under its own deterministic identity.

At takeover the native owner pages firing projections and distinct retained
source keys. Each recovery turn pins its lease epoch. The first turn of a new epoch marks resident projections uncertain before recording any page cursor. A firing slot omitted after another owner closed it must refresh its exact journal row. Page cursors resume after transient failures within their epoch. A turn
reads pages of 100 firing projections and 100 distinct source keys back to back
until both scans finish, irrespective of each key's historical interval count,
and re-checks its epoch after every page; there is no idle wait between pages.
Start and completion (pages, keys, duration) are logged at INFO. Ordinary entry
requires complete recovery. A conservative membership hit selects the new indexed exact-interval
lookup. The matching A2 schema upgrade and private lease marker
`terminal_observations: 2` are required.

Selection preserves ordinary input order. The native retry stage first applies
send-resolved, then the action reader fixes the webhook prefix before any
identity enrollment or reservation. The group log retains ordinary membership
after a successful truncated send. A limited batch with an unverifiable input waits for a fresh group. A direct sibling accepted beside a covered member enters the ordinary group log. Its next flush uses that receipt and preserves the covered member’s durable repeat deadline. A partial group-log update retains previously acknowledged siblings still present in the same state. Only members actually selected for
provider entry receive a claim. Prior confirmed terminal contacts may be
elided without admitting members beyond the original prefix. An ordinary
firing copy cannot consume an expired source's clear. A pending reservation
checks frozen source labels, annotations, generator URL, exact times, managed
identity, and wire resolution state across retries and owner replacement. With the feature disabled, the existing native pipeline handles ordinary traffic. An enabled reader preserves legacy contact only for a proven untracked resident. Loss of canonical consumer compatibility fences signed entry immediately and preserves original-token settlement. An active supported reader rejects a reload to unsupported destinations. The stock HTTP callback uses its exact private destination and bearer credential. HTTPS also requires the commissioned CA and certificate verification.

Measure three separate workloads. A proven untracked direct destination should
add no journal HTTP or SQL operation on the negative path. First canonical
binding pays for durable native identity creation. Repeated canonical no-policy
traffic includes lifecycle, delivery and coverage costs. D1–D3 must keep this
cohort in the same-work before/after latency comparison and meet the existing
5% threshold. Measure a 150-minute loaded interval plus drain. Timings from
static inspection or source compilation cannot establish these properties.

## Active Alerts severity

The existing version 2 page sorts and filters the effective routing view. Its
optional `source_severity_by_fingerprint` map contains source severity only when
it differs from the effective severity on the same selected page member. The
map uses the immutable provider fingerprint already carried by each record.
This read adds no journal or History queries.
