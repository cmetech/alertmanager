# OSCAR arrival list

OSCARs of a group copy alerts to each other when they arrive. For that, the OSCAR sync service reads a short list of the
alerts that this Alertmanager has just accepted. The list is in memory only. It never refuses an alert, and a slow or
missing reader never holds one up. A read can hold one up only while it copies one page, normally less than 0.1 ms.

The list is not a queue: when it is full, the oldest alert is dropped and counted. There is one reader.

## Enable

`--oscar.arrivals-key-file=<file>` names a file with a key of at least 32 bytes that no other OSCAR flag uses. Without the
flag the route does not exist. An older image refuses the flag.

`GET /api/v2/oscar/arrivals?epoch=<epoch>&after=<position>` with the header `X-Oscar-Arrivals-Key`. The first request has no parameters.

```json
{"epoch": "5f0c...", "next": 42, "gap": false, "more": false, "dropped": 0,
 "alerts": [{"sequence": 42, "storedAt": "...", "restored": false, "fingerprint": "00112233aabbccdd",
   "labels": {}, "annotations": {}, "startsAt": "...", "endsAt": "...", "updatedAt": "...", "generatorURL": "", "timeout": true}]}
```

## Access

- The key is the protection, because the OSCAR proxy passes requests to this server. It is checked before anything else:
  403 means a wrong or missing key, and the request does not turn the list on.
- 404: no key is configured, or the image is older. 400: the parameters cannot be read, or `after` is not a whole number.
- The route has no part in the limit for concurrent GET requests.

## Positions

Every list has a random `epoch`. Its alerts are numbered 1, 2, 3 and so on. Native remembers the **last position that it no longer holds** (`first`, 0 at the start) and the **position of the newest alert** (`head`).

| Request | Meaning | Native frees | Answer starts after | `gap` |
| --- | --- | --- | --- | --- |
| Same epoch, `first` <= `after` <= `head` | Everything up to `after` is published | up to `after` | `after` | false |
| Same epoch, `after` < `first` | Alerts were pushed out before the reader got them, or an old request came late | nothing | `first` | true |
| Same epoch, `after` > `head` | Reader error | nothing | `first` | true |
| Another epoch, or none | First read, restart of native, or no read for 60 seconds | nothing | `first` | true |

- `next` is the position of the last alert in the answer. Without alerts it is the position where the answer starts. The reader sends `epoch` and `next` of the last answer whose alerts it has published.
- A repeated request with the same `after` gives the same alerts again. An answer that got lost costs nothing.
- An answer ends after 500 alerts, or before the alert that would take it above 4 MiB of text. **Exception:** a single alert with more than 4 MiB of text is sent complete and alone in its answer. Text means the bytes of all label names, label values, annotation names, annotation values and the generator URL, before JSON encoding.
- `more` is true when others wait; ask again at once. Every answer brings the position forward by at least one while alerts wait.
- There is one reader, with one request at a time.
- `dropped` is how many unconfirmed alerts were pushed out since this list began.

## Rules for the reader

- The first read turns the list on. It is dropped 60 seconds after the last read. While sync is off, do not read.
- The list holds 10,000 alerts or 32 MiB of text. The newest alert is always kept, also when it alone is larger.
- After a `gap`, get all open alerts (`GET /api/v2/alerts`) and compare them with what was published. An alert that is
  missing there is not proof of an end: after a restart this server knows only what was sent or loaded again.
- `restored` marks an alert that was loaded again, for example after a restart, or got its first start time back. Publish
  it only when it differs from the last published state.
- Repeats of an open alert are in the list like any other alert, also after a restart.
- `timeout` is true when the sender gave no end time. When `restored` is true, `timeout` can be false
  although the sender gave none, because the saved state does not hold it; then keep the last known value. `endsAt` is then the time at which the alert would be closed. An end
  by timeout makes no entry. The removal of ended alerts from memory makes none either.
- A webhook message that native ignores because it is older than the stored one (OSC-1807) makes no entry.
  Annotations that start with `__oscar_` are for this server only; do not publish them.

## For maintainers

`provider/mem` calls the state observer after each stored alert, inside its lock: `storeLocked` and `applyOrdered`. A new
way to store an alert must call it too, and a new way to load an alert again must use `provider.WithRestored`. Code:
`api/v2/oscar_arrivals.go` and `oscarstate/feed.go` (`Take`). Limits for the added time and how they were measured are in the
plan of OSC-1761; run `go test ./oscarstate ./api/v2 ./provider/mem -run xxx -bench "TakeLocked|Arrivals|ManagedBatchObserver" -count 5`.
