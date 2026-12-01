# Node availability, sponsorship and the monthly cost split

A LEOScope node is a Starlink dish that someone hosts. A node can sit on
Starlink's standby plan, where the dish still answers its local gRPC API so the
dashboard keeps its telemetry, or be fully active. LEOScope pays the monthly
subscription of an active node. Research groups sponsor that cost by bidding
for a month of a node.

Code: website `fast_backend/node_service.py` (rules and storage), its endpoints
in `fast_backend/main.py`, the page `frontend/src/components/NodeAvailability.js`;
orchestrator `orchestrator/datastore.py`, `orchestrator/orchestrator.py`,
`orchestrator/reconciler.py`.

## Modes

| Mode | Meaning | Experiments |
|---|---|---|
| `active` | Full Starlink service | Run as normal |
| `standby` | Starlink standby plan; telemetry only | None: new ones are refused, existing ones are paused |
| `activating` | An admin activated the subscription and is waiting for the node to join | Still paused |

- **Who changes modes.** Only admins (`PUT /api/admin/node-service/{nodeid}/mode`).
  Everyone signed in sees every node's mode and online status, and the
  public dashboard (`/api/get-nodes-dash`) carries `service_mode`.
- **Activation is automatic.** An admin changes the plan in the Starlink account,
  then presses **Activate**. The node becomes `active` on its first heartbeat
  *after* that moment. The orchestrator makes this change in `report_heartbeat`,
  which is atomic, so only one heartbeat performs it. The website does the same
  from `nodes.last_active` as a safety net, in case it sees the heartbeat first
  or the orchestrator runs older code. The website's background loop then
  emails the admins, the host and that month's sponsors, once.
- **Manual override.** **Set active now** and **Standby** take effect at once,
  for when an admin knows the state for a fact. The host and the month's
  sponsors are emailed.
- **A node with no record is active.** That covers every node from before modes
  existed, so deploying this changes nothing until an admin acts.

### What standby does at the orchestrator

- `schedule_job` refuses a standby or activating node, and a standby server node.
- `get_jobs_by_nodeid` and `get_tasks` give the node itself an empty list.
  The node's scheduler syncs to it, removes its cron jobs, and gets them back on
  the first sync after the node is active again. No node-side change was needed.
  Anyone else asking still sees what is scheduled there.
- The reconciler does not report occurrences as MISSED when they fall inside a
  standby period. It reads the node's recorded `mode_history`, so this holds
  for past times too.

> **Assumption to check:** activation is detected by the node's heartbeat. If a
> node keeps heartbeating through standby (Starlink's standby plan still gives
> a slow connection), it turns active within one scheduler tick (~10 s) of
> **Activate** being pressed. So press it only once Starlink shows the full plan
> active. A heartbeat from *before* the press never counts.

## Bids

- **Who bids.** A supervisor offers to sponsor one node for one calendar month
  (UTC), up to a maximum (`POST /api/node-service/{nodeid}/bids`). Every admin
  is emailed. If the email fails, the bid is still recorded and shown in the
  admins' queue.
- **What a bid must satisfy.**
  - The node has a monthly cost set.
  - The month is this one or up to `LEOSCOPE_SPONSOR_MAX_MONTHS_AHEAD` (12) ahead.
  - The maximum is between 0.01 and the node's monthly cost, with at most two
    decimals.
  - Each group has one open (pending or accepted) bid per node and month. A
    unique index enforces this.
  - The month has not been settled.
- **Admin decisions.** Admins accept or reject pending bids, and can cancel an
  accepted one before settlement. A bid for a month that has ended can only be
  rejected. Every transition is atomic, and the supervisor is emailed.
- **Withdrawal.** The supervisor can withdraw a pending bid at any time, and an
  accepted one only before its month starts. After that the group is committed.

## The monthly split (`allocate_cost`)

At the end of a month an admin settles it
(`POST .../cycles/{YYYY-MM}/settle`), optionally entering what Starlink
actually charged. The split is frozen, can be settled only once, and each
sponsor is emailed their share. Before then a live preview is available. Admins
see all rows; each sponsor sees only their own row and the totals.

Each accepted sponsor gets a weight:

    weight = R × coverage share + (1 − R) × use share
    use share = B × bytes share + (1 − B) × time share

- **coverage**: how long they backed the node that month, from acceptance
  (or the month's start) to the month's end. Keeping a node available is worth
  something even when nobody runs on it.
- **time**: their group's runs on the node in the month, start to end, clipped
  to the month.
- **bytes**: the traffic of those runs, measured by the node's bandwidth guard
  and reported on the run record (`download_bytes` / `upload_bytes`, new proto
  fields).
- Defaults `R = 0.3` (`LEOSCOPE_SPONSOR_RESERVATION_WEIGHT`) and `B = 0.5`
  (`LEOSCOPE_SPONSOR_BANDWIDTH_WEIGHT`).

Fallbacks, all recorded in the settlement's `basis`:

- If any sponsor's run lacks measured bytes (older node software, host
  networking), the use share goes by time only, so it is never skewed by
  half-measured data.
- If nobody used the node, the use share goes by coverage.

Guarantees, with exact rational arithmetic and integer minor units (pence):

- Nobody pays more than their maximum. A sponsor whose fair share passes their
  cap pays the cap, and the excess is spread over the others by weight.
- Shares add up to the charge exactly. If all the caps together fall short,
  the remainder is shown as LEOScope's **subsidy**.
- Rounding uses the largest remainder method, with ties broken by id, so the
  same inputs always give the same answer.
- With no sponsors, LEOScope covers the whole month.

These invariants are checked by 400 randomized tests
(`fast_backend/tests/test_node_service_split.py`).

Runs by non-sponsors on a sponsored node are allowed and are not charged.
Admins see them in the preview as "unsponsored usage".

## Settings (website `.env`, all optional)

| Variable | Default | |
|---|---|---|
| `LEOSCOPE_SPONSOR_RESERVATION_WEIGHT` | `0.3` | R above |
| `LEOSCOPE_SPONSOR_BANDWIDTH_WEIGHT` | `0.5` | B above |
| `LEOSCOPE_NODE_COST_CURRENCY` | `GBP` | Default currency for new prices (GBP, USD, EUR) |
| `LEOSCOPE_SPONSOR_MAX_MONTHS_AHEAD` | `12` | How far ahead bids may be made |
| `LEOSCOPE_NODE_ONLINE_SECONDS` | `600` | Heartbeat age that still counts as online |
| `LEOSCOPE_NODE_SERVICE_POLL_SECONDS` | `20` | Background activation check and notice interval |

## Collections (all website-owned, in the shared `leotest` database)

| Collection | Contents |
|---|---|
| `node_service` | One record per node: mode, history, monthly cost. The orchestrator reads it, and writes only the activating → active change. |
| `node_sponsor_bids` | Bids |
| `node_cost_settlements` | Frozen monthly splits, one per node and month |
| `node_service_events` | Audit log of mode changes, prices, bids and settlements |

Nothing is added to `nodes` documents: the orchestrator builds `LeotestNode(**doc)`
from them, and an unknown field would break `get_nodes`.
