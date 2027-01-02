# Keel

Go building blocks for a media app that sits on a public URL, calls paid APIs, and runs on one box.

Every product built that way needs the same machinery underneath it. A gate so the URL is not an
open wallet. Long work that outlives its request and reports progress. Media stored privately and
served with seeking. ffmpeg that dies with its job. A record of what everything cost. Settings in
one TOML file with secrets that resolve where they live. Keel is that machinery, so each product
stops rebuilding it.

Keel is a set of small packages, not a framework. Each one takes a `Config`, returns a concrete
type, and hands back `http.Handler` values that `net/http` serves. Nothing reads the environment,
nothing logs on its own, and nothing panics.

## Install

```bash
go get github.com/nrynss/keel@v0.11.0
```

Go 1.27.5 or newer. The `ffmpeg` package runs the `ffmpeg` and `ffprobe` binaries, so install those
if you use it. Pin ffmpeg 9.0.1: the media tests and CI assert durations exactly on that version,
and other versions may differ by milliseconds. For example, install the static build with
`docker create mwader/static-ffmpeg:9.0.1`, then `docker cp` both binaries out of it. Everything
else is pure Go, and `CGO_ENABLED=0` builds the whole module.
`sandbox/boxlite` is a separate module that needs cgo, and only its users download it.

## Packages

| Package | Does |
|---|---|
| `wire` | The error envelope shared by gate, upload, and direct app routes, plus the event frames stream and job publish |
| `id` | Unguessable 128-bit ids in lowercase hex, for anything served in public |
| `gate` | Per-client and global token buckets, plus an optional passcode, in front of the routes that spend money |
| `stream` | Topic broker and server-sent events, with heartbeats, a non-blocking slow-subscriber policy, and best-effort replay after Last-Event-ID |
| `job` | Long work started by a short request, observed over `stream`, durable across restarts |
| `mediastore` | Blobs under unguessable ids on a storage backend, with the disk store built in, a read path for local tools, Range serving, retention sweeps and a snapshot that restores the same ids |
| `mediastore/s3` | The blob backend for an S3-compatible object store, with presigned GET serving after the app's own authorizer, a proxy fallback with Range support, an opt-in presigned PUT issuer and multipart sessions whose records live in a SQLite session store with a sweep for abandoned ones and whose completion verifies size and digest before the row, compiled only by apps that keep bytes off the box |
| `upload` | Resumable chunked uploads that land in `mediastore`, resumable by id after a dropped connection |
| `photo` | Normalises an uploaded photo: EXIF orientation applied to the pixels, metadata stripped, resized under side and pixel caps, re-encoded under a byte cap |
| `sqlite` | One SQLite file with WAL and synchronous FULL, so an acknowledged write survives a power cut once the file's creation window has passed, plus a writer handle, a read-only reader pool, namespaced migrations and online backup |
| `ffmpeg` | ffmpeg and ffprobe bound to a context, with a bounded wait on shutdown |
| `probe` | A media file's streams read in one typed call, with rotation and variable frame rate stated explicitly, scene cuts at a set threshold, stills at chosen times, and the audio extracted to a deterministic WAV |
| `duration` | WAV and MP3 length read from the bytes themselves, for a runtime that ships ffmpeg without ffprobe |
| `cost` | Prices in the minor units of one denomination, USD nanodollars by default or a provider's credit, a ledger of charges that name their unit, budgets that refuse before a call, keyed budgets that divide one pool by owner, grants that lapse, and a meter that drives an in-memory or a durable budget and records each settle in an app-chosen charge sink |
| `cache` | Content-addressed reuse of paid generations, keyed on a canonical hash of the request, with one make per key across concurrent callers, age expiry, and optional caching of permanent refusals |
| `throttle` | Retry of a paid call that failed for a reason a wait can clear, with full-jitter backoff, provider retry-after hints, separate attempt budgets, pacing of call starts under a per-minute cap shared by name, an optional cap on how many calls run at once, and priority admission between background and interactive attempts |
| `flag` | Runtime flags an operator flips without a restart, read through to the store with a declared default for a missing row |
| `caption` | Word timings to SRT and WebVTT subtitle files as a pure function, with cues grouped by line length and duration |
| `film` | A title card, captioned stills, and an end card joined by a stream copy, with the length computed in Go |
| `book` | An illustrated PDF of image pages and captions, with the font, margins and page size injected |
| `erase` | A delete that finishes, fanned out over consumer targets with per-target progress, restart-safe resume, and a stuck report that names what is owed |
| `edl` | A cut list rendered into one audio file, with merged ranges, crossfades or cuts at the joins, and two-pass loudness normalisation |
| `fit` | A take stretched or squeezed into a time slot without changing pitch, within bounded ratios, padded with silence at the end when it runs short, and refused with the ratio it would need when it runs long |
| `mix` | Clips placed on named tracks at offsets with gain and fades, an optional looping bed that ducks under keyed tracks, optional two-pass loudness, a pure filter graph builder, byte-identical renders on the pinned ffmpeg, and a mux under a video's copied picture |
| `bed` | A looping music bed mixed under a finished video, with gain and an end fade anchored to a known duration |
| `waveform` | A still plus audio rendered to one video, with the waveform drawn over the scaled and padded still |
| `lease` | Paid sessions with a time cap, a quota, a caller supplied kill switch, settle at close, provider reconciliation, and reclaim of abandoned rows |
| `config` | TOML settings, and secret references that resolve from the environment, a file, a directory or a command, never holding a value in the file |
| `config/source` | The five built-in secret sources that a `config.Registry` carries |
| `fetch` | A user-supplied link fetched under an address policy enforced at dial time, with scheme, port, redirect, size, time and content type caps, and preview metadata read from the page |
| `outbox` | Events written durably on this box first, replayed in insertion order to an app-supplied sink, with spent attempts counted and reported |
| `providertask` | Provider tasks recorded by idempotency key, created once, polled to a verdict, driven by one process at a time under a lease, with a query window refusal and jittered backoff |
| `revision` | Document history with compare-and-set commits that refuse a stale parent with the head, pinned approved takes that pruning spares, proposals that apply only when a person accepts them, and keyset-paged listings of a document's history and proposals and of an owner's documents |
| `identity` | Guest sessions resolved from a signed cookie or a bearer token, sign-in by emailed code or an external provider, guest upgrade with a conflict rule, and account deletion as one resumable job |
| `sandbox` | One bounded workload in a fresh provider environment, with staged inputs, streamed output, declared artifacts collected after a zero exit, and destruction on an independent context when the id is known |
| `sandbox/sandcovery` | The Sandcovery REST provider for sandbox, with one-shot create and exec requests, streamed output, and chmod staging for executables |
| `sandbox/boxlite` | The embedded BoxLite provider for sandbox, with one local KVM micro VM per run and no network, in its own module because it needs cgo |

The table lists the packages an application imports, and the paragraph below it names the SQLite
store packages. The one exception is `tools/conventions`, which serves this repository's own
checks and no consumer, so it takes no row.

The stores that need SQLite live one directory down, in `cache/sqlitestore`,
`job/sqlitestore`, `mediastore/sqlitestore`, `mediastore/s3/sqlitestore`,
`cost/sqlitestore`, `flag/sqlitestore`, `lease/sqlitestore`, `outbox/sqlitestore`,
`providertask/sqlitestore`, `revision/sqlitestore` and
`identity/sqlitestore`. Only those
packages import a SQLite driver, so an app that uses `gate` alone never
compiles one. The driver's own dependency chain follows the same rule,
so no package outside those directories reaches a chain module either.
The TOML parser stays the same way behind `config` and
`config/source`, so an app that uses `gate` alone never compiles it either.
The PDF library stays behind `book` the same way. The object storage
client stays behind `mediastore/s3`, so an app that keeps blobs on disk
never compiles it.

## Using it

### Guard what spends money

```go
g, err := gate.New(gate.Config{})
if err != nil {
	return err
}

handler, err := g.Protect(gate.Rule{
	Name:      "render",
	PerClient: gate.Limit{Burst: 3, Every: time.Hour},
	Global:    gate.Limit{Burst: 100, Every: time.Hour},
}, renderHandler)
```

Every rule carries two buckets. The per-client bucket is fairness between callers, and it is keyed
on an address a client behind a proxy can forge. The global bucket is what actually bounds spend.
A refusal takes no token from either bucket and answers with the `wire` envelope.

### Run long work and report progress

A request that starts work returns an id at once. Nothing holds a response open, because a proxy
in front of the app may cut a request at 100 seconds.

```go
db, err := sqlite.Open(ctx, sqlite.Config{Path: "app.db"})
store, err := jobsql.Open(ctx, jobsql.Config{DB: db})
runner, err := job.Open(ctx, job.Config{Broker: stream.New(stream.Config{}), Store: store})

jobID, err := runner.Start(ctx, func(ctx context.Context, progress func(job.Progress)) ([]byte, error) {
	progress(job.Progress{Stage: "encode"})
	return []byte("mp3-bytes"), nil
})
```

The job keeps the request's values and drops its cancellation, so a client that goes away does not
kill the work. State lives in SQLite, so a restart does not lose it. Unfinished work comes back as
`interrupted` rather than running again, because a repeat of a paid call spends the money twice. A
kind that is safe to repeat opts in. A replacement attempt inherits the interrupted record's
progress snapshot, so a resume hook rebuilds from the last report even when the replacement dies
before its first one or waits queued at a saturated kind.

The browser follows the job over server-sent events:

```go
mux.HandleFunc("GET /jobs/{id}/events", func(w http.ResponseWriter, r *http.Request) {
	broker.ServeTopic(w, r, job.Topic(r.PathValue("id")))
})
```

Subscribe first, then read the job's state. The broker retains the terminal event for the bound in `stream.Config.Retain`, one minute at defaults,
so a subscriber that joins within retention still learns the outcome. A reconnect sends `Last-Event-ID`. When that id is still in the topic's ring (`stream.Config.Replay`, 512 events by default), `ServeTopic` writes every later frame with its original id before following the live subscription. Event ids increase for the life of the broker. A topic that is dropped and created again does not reuse them. An old cursor therefore cannot select the new ring's tail. A cursor the process has forgotten, a missing header, or `0` is a fresh subscribe: no replay and no error. A cursor equal to the retained terminal ends the response with nothing further to send. Ping comments are not replayed. The ring is dropped with the topic, so a miss still falls back to the job's stored state. A new process reuses numeric ids. Ring membership therefore cannot prove continuity across a restart. Use `ServeTopicSnapshot` when a reconnect must not trust an old cursor. It subscribes first and ignores `Last-Event-ID`. It sends a `reset` frame with id `0` and data `{}` before live events. Events published during that setup buffer on the subscription. A retained terminal event follows the reset frame and ends the response. The reset frame is not stored and consumes no broker sequence number. The client fetches one authoritative snapshot on open. It buffers live changes while reading it and applies only newer revisions. The reset frame clears the transport cursor and must not trigger a second fetch.

### Store media privately and serve it with seeking

```go
index, err := mediasql.Open(ctx, mediasql.Config{DB: db})
store, err := mediastore.Open(ctx, mediastore.Config{Dir: "blobs", Index: index})

blobID, err := store.Persist(ctx, reader, mediastore.Put{
	ContentType: "audio/ogg",
	Owner:       "alice",
	Visibility:  mediastore.Private,
})
```

Blobs are private by default. A private blob is served `private, no-store` and only through the
authorizer the config carries, and a refused request gets a 404 rather than a 403, so a refusal
does not confirm the blob exists. A public blob is cached forever under its unguessable id. The
handler answers Range requests, which is what audio and video seeking needs.

Bytes reach disk before the row that names them, so a crash never leaves a row pointing at nothing.
One boundary applies. Open creates the blob directory when it is absent but never syncs its parent
directory entry. A power cut inside the directory's creation window can take the whole directory and
every blob in it, while the acknowledged rows survive and point at nothing. Past that window the
promise holds. The sweeper reclaims orphans and evicts whole groups over a byte budget.

`Snapshot` writes `manifest.json` plus one file per blob, into a sibling directory that replaces `dir` only when the manifest is complete. `dir` is cleaned first, so a trailing separator does not leave a stray directory. `.` is refused, and so is the store's own blob directory. An existing path is replaced only when it is an empty directory or already contains `manifest.json`. A regular file, or a directory of unrelated files, is left untouched. The committed directory is always mode 0755, even when the previous snapshot was tighter. That is the portable-fixture contract. Private blob bytes in the fixture are readable to any local user who can traverse its parents, so a confidential snapshot belongs under a directory those users cannot traverse. A failed refresh leaves the previous snapshot in place. `Selection` is either an id list or an exact owner match. It is not an owner prefix, and a selection that matches nothing is refused. `Restore` recreates those blobs with the same ids, content types and visibility, stamps them with the store clock rather than the captured creation time, and refuses a hash mismatch or an id that is already stored. Cleanup after a failed restore deletes by id and does not notice another caller that deleted one of those ids and created it again before the call returns. A restored row is an ordinary row. Visibility is copied, and it is not a retention pin. `Protected` and `Retain` are. `Put.CreatedAt` lets a caller stamp a creation time. Restore leaves it zero on purpose, so an old fixture is not swept on arrival.

### Accept a recording that survives a dropped connection

`upload` takes a file in chunks, each with its own hash, in any order. A repeat of the same chunk
is accepted. A chunk whose hash differs is refused. Completion assembles the chunks, verifies the
whole file, and persists it into `mediastore` under an id the client already knows.

```go
handler, err := upload.New(upload.Config{Dir: "staging", Store: store})
mux := http.NewServeMux()
handler.Mount(mux)
```

### Normalise an uploaded photo

```go
res, err := photo.Normalize(ctx, r, photo.Config{
	MaxLongSide:   1024,
	MaxBytes:      10 << 20,
	Format:        photo.JPEG,
	Quality:       85,
	MaxPixels:     100_000_000,
	MaxInputBytes: 32 << 20,
})
```

`photo` takes one uploaded image and returns the bytes a paid model or a store can accept. It
decodes JPEG, PNG and WebP, applies the EXIF orientation to the pixels, resizes under the side
limits without ever enlarging, and re-encodes from the decoded pixels. The re-encode is what
strips metadata, so no EXIF, XMP or ICC block from the input survives. The decode set is the
package's own, so a binary that links other image decoders does not widen what an upload can
be. The result carries a SHA-256 of the normalised bytes, so the same pixels uploaded twice
hash to one cache key, whatever metadata each upload carried.

Refusals are deterministic. Each is a `photo.Error` whose `Code` maps into the `wire` envelope,
with a sentinel behind it for `errors.Is`. The codes are `unsupported_format`, `heic`,
`too_many_input_bytes`, `too_many_pixels` and `output_cannot_fit`. The HEIC refusal sniffs the
ISO BMFF brands before the rest of a large upload is read. The pixel cap reads the header alone
before any full decode, which is what bounds a decompression bomb. When a byte cap is set
and the output is over it, the JPEG quality steps down to a floor, then the scale steps down, and
the last floor refuses. Orientation is read only from a JPEG APP1 Exif segment, so a PNG or WebP
input is trusted to be upright.

### Count what it cost, and refuse before you overspend

```go
budget, err := cost.NewBudget(cost.USD(150))
if err := budget.Reserve(cost.USD(4.50)); err != nil {
	return err // over budget, before the paid call
}
// make the paid call, then record what it really cost
budget.Settle(cost.USD(4.50), actual)
```

`cost.Price` counts the minor units of one denomination in an `int64`, so no rounding creeps in.
The zero denomination is USD nanodollars, which is what every budget and charge counted before
denominations existed. `cost.NewBudgetIn` and `cost.NewKeyedBudgetIn` bound a pool of a
provider's credit instead, and every budget and account reports its unit through `Denomination`.
A `cost.Meter` stamps every charge it records with its account's denomination, so a report never
shows a credit pool as dollars. A total that would sum charges naming different denominations
refuses with `cost.ErrMixedDenomination`, and no path converts one unit into another.
`cost/sqlitestore` refuses a charge that names a unit its store does not speak with
`cost.ErrDenominationMismatch`, and refuses to reopen a file under another denomination. A
reopen under another name would silently reprice every recorded amount. `cost.Conversion`
prices a credit in nanodollars for reports alone. No budget, meter or store accepts one, so a
conversion can never move a spending decision.

`cost/sqlitestore` keeps
the ledger and the reservations across a restart, and a reservation that expires releases itself.
A store opened with `Period: cost.DailyUTC` restarts its ceiling every UTC day, and `MonthlyUTC`
every month, so a limit bounds one window rather than all spend ever booked. `Store.Grant` funds
the pool with credit that lapses. The balance is the unexpired grants minus what spend has
drawn. Spend draws from the grant that expires soonest first, and expiry is judged at read and
spend time, so a restart cannot resurrect lapsed credit. An allowance that resets every window
posts one grant per window, keyed by the window's start, which `cost.Period.Start` computes. A
repeated key answers `sqlitestore.ErrGrantRepeated` and changes nothing, so a restart or a
double post cannot fund a window twice. Once a pool holds a grant, that balance bounds
reservations beside the ceiling. A `cost.KeyedBudget` divides one pool by
owner under a global ceiling, so one owner cannot spend another owner's headroom. It divides a
granted pool by owner exactly as it divides dollars. Each owner reserves and settles through its own account from `Owner`.
A `cost.Meter` runs one paid call against an account: it reserves the estimate, runs the work,
and settles the measured price. It frees the reservation on every failure up to the settle.
A call that reports no usage settles at its estimate and says so in the returned `Usage`. The
settle lands in a `cost.ChargeSink`. The in-memory `cost.Ledger` is one sink, and the
`cost/sqlitestore` store is another. An application with its own spend store writes the
one-method sink itself. A charge the sink cannot record is the one failure past the settle.
`Meter.Call` reports it as `cost.ErrUnrecordedCharge`, with a zero `Usage`, so a figure no
store backs is never shown as booked. A call that must settle once per reference passes
`cost.Once` to `Meter.Call`. The account then books at most once per kind and reference pair,
and the sink sees only the charge that booked. A resume or a retry of the same work leaves the
books exactly as the first run wrote them. A reference that legitimately carries several charges
calls `Call` without it.

The account is a `cost.ContextAccount`, which takes the call's context and hands back a
`cost.Hold`, and `cost.NewContextMeter` builds the meter over it. The durable store backs a
meter that way, with no hand-written reserve, settle and release:

```go
meter, err := cost.NewContextMeter(store.Account(), store)
account, err := sqlitestore.NewKeyedBudget(store).Owner(ctx, "team-a")
teamMeter, err := cost.NewContextMeter(account, store)
```

The settle, the release and the charge run on a context detached from the call's cancellation,
so a caller that cancels after the work ran still gets its booking and a cancelled call still
frees its hold at once. An in-memory budget offers the same shape through `Budget.Account` and
`KeyedBudget.OwnerAccount`. The older `cost.Account` interface takes no context and returns no
handle, so no durable budget can implement it. It is deprecated and still works with `NewMeter`.

`KeyedBudget.ForgetOwner`
removes an owner's budget, reservations and settle history after its live reservations finish.

`cost/sqlitestore` also quotes a paid action, then runs it once on confirm. `Store.Quote`
returns a quote id and the price in the account's denomination, and holds no budget. The
handler shows the price, and `Store.Run` carries the quote out on confirmation. Run claims
the quote and takes the owner's reservation in one transaction, so the claim is durable
before the work runs. A crash or a retry between claim and work can never charge twice. A
second Run of the same id returns the first outcome and charges nothing. A concurrent Run
in the same process waits for the one that claimed and shares its outcome, and a Run from
another process is refused with the `quote_pending` code. The settled charge lands in the
ledger under the quote's id, so a report can split quoted spend by action. Once the work
succeeds, the settle books even if the caller's context cancels, so a paid action never
finishes unbooked. Before it claims,
Run re-checks the price through the configured `Reprice` callback. A move past
`QuoteTolerance` refuses with the `quote_price_moved` code and carries a fresh quote at the
current price, so the client re-confirms before anything spends. An expired quote refuses
with `quote_expired` and a fresh quote the same way. Every refusal is a `cost.QuoteRefusal`
whose `Code` is one of the stable `cost.CodeQuote` constants, ready for the `wire` envelope.
Expired quotes are swept at open and inside every write a quote drives, so no scheduler is
needed.

### Retry a paid call that a wait can clear

```go
err := throttle.Retry(ctx, throttle.Config{}, func(err error) bool {
    return errors.Is(err, errRateLimited)
}, func() error {
    return provider.Speak(ctx, page)
})
```

`throttle` retries only the errors the caller classifies as worth a wait. The
wait is full jitter across the upper half of each backoff, starting at 20
seconds and doubling up to 90, so a fan-out refused together does not retry in
lockstep. Set `RetryAfter` to a func that reads the wait a provider named in a
refusal, and the wait follows the hint plus a small spread instead. A hint
above `Max` is clamped to it before the spread is added. A hint that is not
positive is ignored, so a garbled value can never shorten a wait. The
package never reads a provider's body.
`throttle.Note` is how a caller marks an error that used up the attempts,
with the same config the call used. One spent attempt reads "1 attempt".

Rate-limit refusals and transient faults draw on separate attempt budgets.
Set `Transient` to a func that claims the transient class, and those errors
retry `TransientAttempts` times, 2 by default, because every further try is
another paid submission. Errors the classifier does not claim get `Attempts`,
3 by default. Set `WaitBudget` to bound the total waiting of one call, whatever
the attempt counts allow. `DefaultWaitBudget` is a value the default
schedule's worst case fits.

A cancelled context ends the wait and the error wraps the context error
together with the call's last error, so `errors.Is` matches either. A job
runner reads the cancellation from the context error and still sees what the
provider said. Permanent errors and exhausted attempts return the provider's
error untouched.

Pacing is the layer before retrying. Set `PerMinute` to a provider's
requests-per-minute cap, and call starts are spaced one interval apart, with
a margin so a late wake-up cannot land two submissions in one window. A
waiter cancelled before its slot arrives gives the slot back, so a
dead call does not delay the next one. A slot that has arrived stays spent.
A per-minute cap is usually account-wide, so calls that name the same window
in `Name` at the same rate share one pacer for the life of the process. An
unnamed rate, or an injected `Now` or `Sleep`, paces on its own, so a test's
clock never leaks into production's. The clock and sleep are injectable
through the config, which is what makes the pacing tests virtual.

`throttle.New` caps how many calls run
at once. The cap is held only while a call runs, and the backoff waits outside
it. `cost.Meter` still reserves and settles. This package only paces the call.

Share one cap between two classes with `throttle.NewPriorityGate`. The example
below allows three calls at once in total. It reserves one of those places
for interactive work. Background work may use at most two places, even while
the reserved place sits idle. Interactive work may use all three places.
Passing zero as the burst adopts the default bound of four consecutive
interactive grants. An interactive attempt may pass queued background work up
to that bound before background work goes next. Running work is never
interrupted to free a place.

```go
gate, err := throttle.NewPriorityGate(3, 1, 0)
if err != nil {
    return err
}
batchErr := gate.Retry(ctx, cfg, retryable, submitPage, throttle.Background)
urgentErr := gate.Retry(ctx, cfg, retryable, submitPage, throttle.Interactive)
```

Admission is granted before pacing on the first attempt. Admitted pacing
keeps its place, so later interactive work cannot preempt it. Both classes
still draw on the one pacer for a named rate. Each retry rejoins admission
for its class, and the backoff between attempts holds no place.

### Run a provider task that survives a restart

A create call returns a task id. A status call reports running, succeeded or failed. A result call
carries the outcome, and its link expires within hours. `providertask` drives those three calls
under an idempotency key, so the same key never creates twice.

```go
tasks, err := tasksql.Open(ctx, tasksql.Config{DB: db})

spec := providertask.Spec[rendered]{
	Create: func(ctx context.Context) (string, error) {
		return client.Start(ctx, request) // the provider client stays in the app
	},
	Status: func(ctx context.Context, taskID string) (providertask.Status, error) {
		st, err := client.Task(ctx, taskID)
		if err != nil {
			return providertask.Status{}, err
		}
		return providertask.Status{
			State:    st.Phase,
			Code:     st.ErrorCode,
			Progress: job.Progress{Stage: st.Step},
		}, nil
	},
	Result: func(ctx context.Context, taskID string) (rendered, error) {
		return client.Fetch(ctx, taskID)
	},
	Keep: func(ctx context.Context, v rendered) error {
		return media.PersistWithID(ctx, "upscale-"+key, bytes.NewReader(v.Bytes),
			mediastore.Put{ContentType: "image/png", Owner: owner})
	},
}

outcome, err := providertask.Run(ctx, providertask.Config{
	Window:   24 * time.Hour,
	Deadline: 10 * time.Minute,
}, tasks, key, spec)
```

`Run` claims the key in SQLite and records the task id before it polls. A restart that runs the same
key finds the recorded task, polls it to its verdict, and never calls Create again. A recorded
success is fetched and kept again without a new create, and a recorded failure returns the stored
provider code without touching the provider.

A provider task is created once and settled once, across processes, including after a crash or a
leader stall past its lease. One process drives a recorded task at a time. Another takes over only
after the driver's lease expires or is released. The claim carries that lease. The driver renews it
on a timer of its own, at about a third of the lease length, so a slow create never costs it the
drive. A renewal the store cannot write waits for the next tick, because an error names no new
owner, and a renewal the row refuses ends the drive. The lease length is about three `PollCeiling`s
with a thirty-second floor. A Run that takes a recorded task wins the lease before it resumes. One
that finds the lease held waits like an in-process joiner, reading the row until the verdict lands
or the lease expires under it. A waiter tries the takeover itself whenever the lease expires mid
wait, so a dead leader never strands its waiters. A drive that ends without a verdict releases the
lease, and `Finish` clears it, so the next Run takes over at once. The driver checks its token
immediately before it settles, and `Finish` refuses a token the row no longer carries. A leader
stalled past its lease therefore neither books twice nor overwrites the verdict, and a `Finish` the
row refuses sends the Run to the recorded outcome, because the driver that took over owns the
verdict and the settle. Takeover compares timestamps, so processes sharing a store must share a
clock, or keep their skew well below the lease length.

A recorded task that still runs when its age passes the provider's query window refuses with
`ErrWindowExceeded` and the stable code `task_window_exceeded`. The provider may no longer answer
for it, so polling it would spin. A recorded verdict is honoured at any age, read back from the
row. A Run that finds no outcome inside its deadline refuses with `ErrTaskPending` and
`task_pending`, whether the key still carries no task id or a recorded task has not finished. A
create that failed mid call leaves its key in that state on purpose, since the provider may have
created the task even though the answer was lost. Every later Run of a burned key waits out its own
deadline, thirty minutes by default, before refusing. `Store.Release` removes a still empty claim,
which is the deliberate recovery once nothing is believed to have landed.

Polling waits on the upper half jitter `throttle` uses, from `PollBase` to `PollCeiling`, bounded
by `Deadline`. Each wait spans half the current step to the whole step, so the first wait lands
between half `PollBase` and `PollBase`. A Status error the `Retryable` classifier calls transient
waits on that curve, and anything else comes back at once. The deadline passing in the poll
refuses with `ErrDeadline` and the code `task_timeout`. A deadline inside the create, result or
price call surfaces as the context's own error instead. Every drive that ends without a verdict
releases the lease, so a later Run resumes the task without waiting for the lease.
A failed verdict is a `TaskFailure` carrying the provider's error code, and it is never retried.

`Keep` copies the result somewhere it outlives the link, before `Run` returns. It runs once per Run
that reaches the result, so a repeat must land on the same bytes, which a name derived from the key
gives you.

With a `Meter` configured, the Run that creates the task reserves the `Estimate`, settles it on
success, and frees it on failure. `Spec.Price` settles a measured price instead of the estimate, and
`ChargesOnFailure` books the estimate for a provider that charges for failures. A refused
reservation releases the still empty claim, so the key stays usable. Every settle lands in the
charge sink under the key as its reference, and settles through the meter's once option, so a key
books at most once. Concurrent Runs of one key share one flight through a shared `Coordinator`, so
one task settles once and the joiners collect the recorded outcome. The settle and the terminal
record are two writes. A crash between them books nothing on the resume, and the charge the first
settle booked stands. The lease narrows the window further, because one process drives a recorded
task at a time, and the driver that stalled past its lease checks its token before it settles.

`Run` publishes progress into the `job` it sits inside, so the browser sees the created stage and
the provider's report over `stream`. Provider webhooks are out of scope, and a later Spec field
could accept one in place of the polling loop. `providertask/sqlitestore` owns the store's
migration, like every other store here.

### Run one file workload in a fresh environment

```go
runner, err := sandbox.NewRunner(sandbox.Config{
    Provider: provider,
    OnID: func(ctx context.Context, id string) error {
        return saveSandboxID(ctx, jobID, id)
    },
})

res, err := runner.Run(ctx, sandbox.Request{
    Argv:    []string{"./tool", "input.txt"},
    Inputs:  []sandbox.File{{Path: "input.txt", Data: inputBytes}},
    Outputs: []string{"output.txt"},
})
```

`sandbox` runs one bounded workload against a caller supplied provider. It stages the named inputs, runs the command with its arguments, streams stdout and stderr to the progress callback, and collects the declared outputs after a zero exit. A nonzero exit reports in `Result.ExitCode` and skips collection. A transport failure reports no exit code, and the run never repeats the command after an uncertain outcome.

The sandbox id reaches `OnID` the moment the provider allocates it. Persist it there, and a later process can call `Inspect` and `Destroy` on the runner to reconcile the same sandbox. Run destroys the sandbox on every path once the id is known. Destruction runs on a bounded context without the caller's cancellation. A cleanup failure returns in `Result.CleanupErr` beside the primary error. Limits bound the run time, each input, each captured stream, and each artifact plus the collected total.

`sandbox/sandcovery` implements that provider over the Sandcovery REST API. It POSIX single-quotes each argv element into one shell command string. It never repeats a create or exec request inside the provider, so a lost reply stays unknown until the caller reconciles it.

For a direct Sandcovery `Create`, generate and persist `CreateSpec.IdempotencyKey` before making the call. Also preserve the unchanged spec, API key, and slug that scope the original outcome, and serialize calls using one key. Sandcovery idempotency keys allow printable non-whitespace ASCII; the provider rejects other characters rather than trimming them. An empty key preserves the default: a fresh key per call.

After `ErrOutcomeUnknown`, including a transport loss or a cancelled or expired context, a caller may retry with the same key, spec, and configuration. It never overlaps another attempt under that key: an id recovered while the original request is in flight belongs to that same original execution. A repeat returns the original stored sandbox id or stored error, even when the sandbox is destroyed or failed. If nothing was allocated or charged, the service may attempt the original creation again instead. Inspect a recovered id before use, and use a new key only for a genuinely new attempt.

Reusing the key with a different body reports `sandcovery.ErrConflict`; another conflict, such as a missing provider credential, can report the same sentinel with the service's reason in its message. A recognized API error stays distinguishable from an uncertain outcome even when it arrives with an unusual status. A generic 5xx response without a recognized code, a 408, or a create whose context wraps cancellation or a deadline joins `ErrOutcomeUnknown`. Retrying remains the caller's decision.

### Run the workload in a local micro VM

`sandbox/boxlite` implements the same provider over the embedded [BoxLite](https://github.com/boxlite-ai/boxlite) runtime. Each run gets its own virtual machine on this host. It needs no account, no daemon and no root.

```bash
go get github.com/nrynss/keel/sandbox/boxlite@v0.1.0
go run github.com/boxlite-ai/boxlite/sdks/go/cmd/setup
```

The second command downloads BoxLite's native library of about 200 MB into the module cache. It does not verify a checksum. `tools/boxlite.sh` shows the same step with a pinned digest. A program that links the library grows by about 140 MB.

```go
provider, err := boxlite.New(boxlite.Config{
	HomeDir: "/var/lib/myapp/boxlite",
	Image:   "docker.io/library/alpine@sha256:49340b346798875b5592e5d420241f2f9cfba5f47e62ebb1446a1b34734e898f",
})
if err != nil {
	return err
}
defer provider.Close()
```

Linux needs read and write access to `/dev/kvm`, which many cloud machines do not offer. The gate covers `linux/amd64` only. BoxLite also supports Apple Silicon, which Keel does not test.

A sandbox has no network. BoxLite v0.18.0 crashes the virtual machine on a host name lookup when the host resolves names through certain system plugins, so the provider offers no network option yet.

A sandbox ends with the process that made it, and `Close` removes its disk. After a crash the disk stays under the home directory until the next `New` there. `Inspect` reports a sandbox of an earlier process as absent. One home directory serves one process at a time.

Command output is text here. BoxLite replaces bytes that are not valid UTF-8. It also drops output once a command is more than 1 MiB ahead of the host, and the run then fails with `boxlite.ErrOutputLost`. Write large or binary results to a file and name it in `Outputs`.

A command that leaves a process in the background with its output still open does not end before its timeout. Redirect the output of such a process.

On Linux, BoxLite v0.18.0 leaves one empty control group behind for each sandbox, under `boxlite` in the control group of the user. They go away when the machine restarts, and `rmdir` removes them earlier.

BoxLite sends usage reports to its vendor by default. `New` turns them off by setting `BOXLITE_TELEMETRY=off` for the whole process. Set `Config.UsageReports` to leave the environment as it is.

### Process a file with a job and progress

The examples in `sandbox/example_test.go` run offline against a fake provider.

```go
go test -run Example ./sandbox/
```

That command is the copyable offline check. The fake stages `input.txt` in memory. It writes the uppercase result to `output.txt`. It reports one stdout chunk with the input length. The job example prints only status, output bytes, and destroy count. The cancel example blocks inside the fake command. It then cancels through the job runner.

```go
provider, err := sandcovery.New(sandcovery.Config{APIKey: apiKey})
if err != nil {
	return err
}
runner, err := sandbox.NewRunner(sandbox.Config{Provider: provider})
```

The shape sits in `liveSandcoveryRunner` in the example file. No example calls it. Supply the key yourself. The provider package reads no environment. Creating a sandbox bills by time at the provider rate until it is destroyed. That bill is real money on a live run.

```go
var chunks int64
runner, err := sandbox.NewRunner(sandbox.Config{
	Provider: provider,
	OnID: func(ctx context.Context, id string) error {
		return saveSandboxID(ctx, jobID, id)
	},
	OnOutput: func(stream sandbox.Stream, chunk []byte) {
		chunks++
		progress(job.Progress{Stage: "running", Current: &chunks})
	},
})
```

Run the same request inside the job work. Report staging before Run starts. OnID runs the moment allocation succeeds. It runs before any staging. Persist the id there in your own store. Key that row by job id. OnOutput reports running with Current as the chunk count. Progress carries stage and counts only. It carries no file bytes. It carries no credentials. Report collecting after Run succeeds.

```go
mux.HandleFunc("GET /jobs/{id}/events", func(w http.ResponseWriter, r *http.Request) {
	broker.ServeTopic(w, r, job.Topic(r.PathValue("id")))
})
```

Subscribe first. Then read the saved state with `runner.Result(ctx, jobID)`. That result is the authoritative snapshot. ServeTopic replays retained frames after Last-Event-ID. It then follows live events. A missed replay still leaves the stored result. Deduplicate the terminal event by job id.

```go
var maxArtifact int64 = 8 << 20
savedID, err := loadSandboxID(ctx, jobID)
if err != nil {
	return err
}
exists, err := runner.Inspect(ctx, savedID)
if err != nil {
	return err
}
if exists {
	body, err := provider.Get(ctx, savedID, "output.txt")
	if err != nil {
		if derr := runner.Destroy(ctx, savedID); derr != nil {
			return errors.Join(err, derr)
		}
		return err
	}
	data, readErr := io.ReadAll(io.LimitReader(body, maxArtifact+1))
	closeErr := body.Close()
	if readErr != nil {
		if derr := runner.Destroy(ctx, savedID); derr != nil {
			return errors.Join(readErr, derr)
		}
		return readErr
	}
	if closeErr != nil {
		if derr := runner.Destroy(ctx, savedID); derr != nil {
			return errors.Join(closeErr, derr)
		}
		return closeErr
	}
	if int64(len(data)) > maxArtifact {
		// Leave the sandbox in place for an operator. Its output
		// is the only copy, and destroying it would lose that copy.
		return fmt.Errorf("sandbox: recovered output passes the %d byte cap", maxArtifact)
	}
	// Persist data here, under the same caps the run used.
	if err := runner.Destroy(ctx, savedID); err != nil {
		return err
	}
}
```

After an interrupted attempt, load the saved sandbox id. Call Inspect on the runner. When it still exists, read any declared output through the provider first. A read failure attempts destruction before the error returns. That path recovers no output, so no billable sandbox strands. An oversized output leaves the sandbox in place instead. Destroying it would lose the only copy. Persist what completes the set, then destroy the sandbox. Only then decide whether a new run is safe. Never reissue the command blindly. Completion is unknown after a lost reply.

Persist collected bytes into the mediastore you already opened. Open that store with `ContentTypes` holding `text/plain` for this fixture. The default set holds no `text/plain` type. Give `Config.Authorize` a func that admits the owning caller. A nil authorizer refuses every private blob with a 404 response.

```go
blobID, err := store.Persist(ctx, bytes.NewReader(res.Artifacts[0].Data), mediastore.Put{
	ContentType: "text/plain",
	Owner:       ownerID,
	Visibility:  mediastore.Private,
})
if err != nil {
	return err
}
```

Name the owner in Put. Set Visibility to Private. Return blobID from the job work in production wiring. A client reads that reference from the stored job result. The stream carries progress and terminal status only. It carries neither the reference nor the file bytes.

Protect the start handler through the gate method form `g.Protect(rule, startHandler)` with a valid rule. That refusal happens before any allocation. Put the run inside the work `meter.Call` runs.

```go
usage, err := meter.Call(ctx, estimate, "sandbox", jobID, func(ctx context.Context) (cost.Usage, error) {
	res, err := runner.Run(ctx, request)
	if err != nil {
		// Record the spend as unresolved, keyed by res.ID and jobID.
		// A sandbox bills from creation, so a failed run can still
		// have spent provider money. Check the provider record for
		// res.ID before anyone treats the run as free.
		return cost.Usage{}, err
	}
	price, err := confirmedPriceFor(res.ID)
	if err != nil {
		return cost.Usage{}, err
	}
	return cost.Usage{Price: price, Measured: true}, nil
})
```

`Call` reserves the estimate before work runs. Estimated spend is that reservation. Confirmed spend is the settled measured price. Settle only against confirmed units. A sandbox `Result` carries no price. It confirms no units by itself. The confirmed price for one sandbox comes from your provider account record for its id, read by your own code. A work error frees the hold and books nothing in the local ledger. That release proves nothing provider side. Record the spend as unresolved before returning the error, then check the provider record. A sink refusal after settle returns `cost.ErrUnrecordedCharge`. That path booked the spend and lost only the charge row. Surface it for recording instead of treating the run as free. A restart can strand a durable reservation. The store frees it when `ReservationTTL` passes, ten minutes by default. Expiry returns the budget and books nothing locally. It proves nothing provider side. Reconciliation after a restart is the provider record check, not a hold settlement.

### Reuse a paid generation

```go
type speechKey struct {
    Provider string
    Model    string
    Voice    string
    Line     string
    InputSHA string
}

key, err := cache.Key(speechKey{Provider: "speech", Model: m, Voice: v, Line: line, InputSHA: norm.SHA256})
if err != nil {
    return err
}

c, err := cache.New(cache.Config{
    Store:      entryIndex,
    MaxAge:     7 * 24 * time.Hour,
    RefusalTTL: time.Hour,
    Classifier: func(err error) bool { return errors.Is(err, speech.ErrNoFace) },
})

res, err := c.GetOrMake(ctx, key, func(ctx context.Context) (cache.Result, error) {
    out, err := speech.Synthesize(ctx, req)
    if err != nil {
        return cache.Result{}, err
    }
    blobID, err := media.Persist(ctx, bytes.NewReader(out.Bytes), mediastore.Put{
        ContentType: "audio/ogg",
        Group:       "cache-speech",
    })
    if err != nil {
        return cache.Result{}, err
    }
    doc, err := json.Marshal(cachedSpeech{Blob: blobID, ContentType: "audio/ogg"})
    if err != nil {
        return cache.Result{}, err
    }
    return cache.Result{Payload: doc, ContentType: "application/json", ChargeRef: chargeRef, BlobID: blobID}, nil
})
```

`cache.Key` hashes a caller struct as canonical JSON, so a key is one struct
away. Struct fields keep declaration order and map keys are sorted, so the
same request hashes to the same key in every process. `photo.Normalize`
returns the input digest in `Result.SHA256`, so the same pixels hash to one
key whatever metadata each upload carried.

`GetOrMake` returns a stored entry, or runs the maker once per key across
concurrent callers. The callers that arrive while the maker runs wait for it
and receive its result, so a double click pays once. Expiry is judged inside
that flight, so callers who arrive together after expiry still trigger one
make. A store read that fails for a reason other than a missing entry is
returned, and no make runs, because a read nothing vouches for is not a
miss.

The payload is bytes plus a content type, so a structured result is as
natural as a media one. A JSON verdict stores its own bytes. A media maker
persists the bytes into a `mediastore` group first, because a provider
result URL expires, and stores a small JSON document naming the blob. The
maker must return bytes that outlive the call.

A failed make is never cached. A failure the classifier marks permanent for
its key is stored as a refusal and served for `RefusalTTL`, then it reads as
a miss again. The package never decides permanence itself. Entries expire by
age, and an expired entry behaves exactly like a miss.

`Invalidate` removes the entry under one key. It waits for calls already in
progress for that key to finish before it deletes. A write such a call lands
therefore lands before the delete. It cannot recreate the entry after
`Invalidate` succeeds. A call in progress can still finish for its current
waiters. After `Invalidate` succeeds a fresh `GetOrMake` call misses and runs
its maker again. Deleting a key with no entry succeeds. The boundary holds
inside one `Cache` instance only. It makes no promise across processes. A
store with no deletion support makes `Invalidate` return
`cache.ErrDeleteUnsupported`. `cache/sqlitestore` supports deletion. Its
`Delete` removes only the entry row.

Eviction rides the mediastore group that holds the blobs. The entry carries
the blob id its payload names, and `entryIndex.Sweep` deletes the rows whose
blob a retention sweep dropped. Run that sweep beside the mediastore
sweeper, with `Present` wired to the index, and rows past their age go in
the same pass. Multiple cache levels are multiple `cache.Cache` instances
with their own Config and key structs. Give each level its own key structs
or its own store namespace, which owns its own table.

### Flip a switch without a restart

```go
paid := flag.Bool{Name: "paid_calls", Default: true, Help: "switch paid calls on"}
on, _, err := store.Bool(ctx, paid)
if _, err := store.SetBool(ctx, paid, false); err != nil {
	return err // the operator flipped it, no deploy involved
}
```

`flag` declares one boolean or small text value with the time it last changed. Every read goes
through to the store, because a check is one indexed row and a cache adds an invalidation nobody
tests. A name with no stored value reads as its declared default, so a missing row is never a
silent off. `flag/sqlitestore` owns its namespaced migration, like every other store here.

### Render a transcript as subtitles

```go
cues := caption.Group(words, caption.Config{LineLength: 40, MaxDuration: 3 * time.Second})
if err := caption.SRT(w, cues); err != nil {
	return err
}
```

`caption` turns word timings into SRT and WebVTT as a pure function that writes to an
`io.Writer`. `Group` joins words into cues under a line length and a duration cap, and it never
splits a word. One cue list renders to either format. Times format exactly with no floating point
drift, so a cue at one hour reads `01:00:00,000` in SRT and `01:00:00.000` in WebVTT.

### Delete until every target confirms

```go
eraser, err := erase.New(source, erase.Config{})
jobID, err := eraser.Start(ctx, runner, ref, targets)
report, err := eraser.Inspect(ctx, runner, jobID)
```

`erase` fans a delete out over targets the consumer registers. The library owns the fan-out, the
retry, and the record of which targets confirmed. It never owns the list, so a `Source` rebuilds
the list from the ref when a run resumes. Progress is per target, so a resumed run retries only
what has not confirmed. A target that reports already gone counts as confirmed, because deleting
repeats safely. A target that fails forever leaves a stuck erasure, and `Report` names every
target still owed a delete. The work runs as a `job` kind, so cancellation, limits and resumption
come from there.

### Sign guests in and delete accounts

```go
store, err := identitysql.Open(ctx, identitysql.Config{DB: db})
svc, err := identity.New(identity.Config{
	Store:      store,
	SigningKey: key,
	CodeKey:    codeKey,
	Mail:       sender,
	Eraser:     eraser,
	Targets:    targetsForUser,
})

handler := svc.Middleware(app) // mints a guest on a first visit
runner, err := job.Open(ctx, job.Config{Broker: broker, Store: jobStore, Kinds: svc.Kinds()})
err = svc.BindRunner(runner)
```

A first visit creates a guest user row and a session row. The browser holds a signed cookie that
carries only the session id, and a native client sends the same signed value as
`Authorization: Bearer`. Every request resolves the token against the rows, so `Revoke` takes
effect on the next request. The middleware puts the user into the request context, and `Owns`
checks it against an owner name. `AuthorizeMedia` fits `mediastore.Config.Authorize`, so a
private blob serves only to the session that owns it.

Sign-in arrives by emailed code or through an external provider. The send ceilings refuse before
anything is sent, and a known address and an unknown address get the same answer, so no screen
ever learns who registered. The mail sender is an interface the app implements, and the provider
client stays in the app too. The provider flow runs the authorization code protocol with state,
nonce and PKCE, and keys the identity on the provider subject, never on an address. A sign-in on
a fresh address attaches to the current guest, so the user id never changes and the guest's rows
become the account's rows. An address that already belongs to another user moves the device to
that user, or refuses with the guest data conflict code while the guest still owns app data.

Deleting an account needs a code typed while it is still live, and the verification consumes the
code it checked. The deletion runs as one `job` that fans the erasure out over the targets the
app registers and removes the user row last, so a restart resumes what is left. Every answer
travels the `wire` envelope with stable codes, so screens branch on codes and never on wording.

### Read what a clip holds before you plan an edit

```go
media, err := probe.Probe(ctx, tools, "clip.mp4")
video, _ := media.Video()
w, h := video.DisplaySize()                          // the frame a player shows
cuts, err := probe.Scenes(ctx, tools, "clip.mp4", 0) // 0 is DefaultSceneThreshold, 0.4
stills, err := probe.Frames(ctx, tools, "clip.mp4", cuts, probe.Size{Width: 320}, dir)
format, err := probe.ExtractAudio(ctx, tools, "clip.mp4", "speech.wav", probe.Format{SampleRate: 16000, Channels: 1})
```

`probe` reads every stream of a file in one call: codec, duration, bit rate, sample rate and
channel layout for audio, and width, height, frame rate and rotation for video. Rotation is the
clockwise turn a player applies, so `DisplaySize` swaps the sides for a quarter turn. A clip whose
frame gaps differ is marked `VariableFrameRate`, and its `FrameRate` is then the mean over the
whole stream, so nothing silently assumes a constant rate. `Media.Duration` and the first audio
stream agree with `ffmpeg.Duration` and `ffmpeg.AudioFormat`. `Scenes` returns the cut times, at
millisecond precision, where the scene score passes the threshold. `Frames` writes one PNG per
time, and `ExtractAudio` writes the first audio stream as 16-bit PCM WAV with the encoder's
bitexact flags, so the same input gives the same bytes on ffmpeg 9.0.1. Pin that version, as the
Install section says.

### Render a cut list into one audio file

```go
err := edl.Render(ctx, tools, src, edl.Config{Crossfade: 2 * time.Second}, dst,
	edl.Segment{Start: time.Second, End: 10 * time.Second})
```

`edl` cuts the kept ranges out of one source file and writes one normalised audio file. Ranges
that touch or overlap merge first, so no zero length range reaches the filter graph. A join
carries the configured crossfade when both neighbours are long enough, and a hard cut otherwise.
Loudness normalises in two passes: the first measures through the loudnorm filter, and the second
applies the numbers the tool itself wrote; `mix` shares this code. Pin ffmpeg 9.0.1 for this package, as the Install
section says: the duration and loudness pins assert exactly on that version. Every invocation
carries the caller's context, so a cancelled render stops the child.

### Fit a take into a time slot

```go
res, err := fit.Fit(ctx, tools, "line-12.wav", "line-12-fitted.wav", slot, fit.Bounds{})
var tooLong *fit.RatioError
if errors.As(err, &tooLong) {
	// tooLong.Ratio is what the take would need. Resynthesize, or widen the bounds.
}
```

`fit` changes a take's tempo without changing its pitch, so it fills a dubbing or voiceover slot.
The ratio is the take's length over the slot's length. `Bounds` defaults to 0.8 for the slowest
ratio and 1.25 for the fastest. A take that would need a ratio above the fastest is refused with
a `*RatioError` and nothing is written; the library never trims speech. A take shorter than the
slot is slowed as far as the slowest bound allows, and the rest is padded with silence at the
end. The output then holds exactly the slot's sample count at the source rate. `AtempoChain` is
the pure function that splits a large ratio into atempo stages of 0.5 to 2. `Result.Duration` is
measured from the written file. Pin ffmpeg 9.0.1, as the Install section says.

### Place clips on a timeline and render one mix

```go
tl := mix.Timeline{
	Tracks: []mix.Track{
		{Name: "dialogue", Clips: []mix.Clip{{Source: "line-12.wav", Length: 2 * time.Second, Offset: 3 * time.Second, FadeOut: 50 * time.Millisecond}}},
		{Name: "fx", Clips: []mix.Clip{{Source: "door.wav", In: 200 * time.Millisecond, Length: time.Second, Offset: time.Second, Gain: -6}}},
	},
	Bed: &mix.Bed{Source: "score.mp3", Gain: -12, DuckOn: []string{"dialogue"}},
}
err := mix.Render(ctx, tools, mix.Config{Normalize: true, Target: -16}, tl, "mix.wav")
err = mix.Mux(ctx, tools, "picture.mp4", "mix.wav", "final.mp4")
```

`mix` lays clips over each other at offsets, where `edl` joins ranges of one source end to end.
Each clip takes a range of its source, a constant gain in decibels, and fades at either end. Clips
sum into their track and the tracks sum into the mix without normalisation. A bed loops under the
whole timeline and ducks through a sidechain compressor keyed on the named tracks. The duck
defaults are -30 dBFS, ratio 8, 20 ms attack and 400 ms release. `Normalize` runs the same two
loudness passes as `edl`, from shared code. `Build` returns the filter graph as a pure function of
the sorted, validated timeline, and every time in it is counted in samples. The same timeline
renders byte-identical audio on ffmpeg 9.0.1. That promise is for that pinned version only,
since another build may resample or encode differently. `Mux` puts the mix under a video with a
stream copy of the picture. `bed` stays the simple helper for one music file under a finished
video.

### Mix a music bed under a finished video

```go
err := bed.Mix(ctx, tools, bed.Config{}, bed.Input{
    Film: "film.mp4", Bed: "bed.mp3", Duration: filmLength, Output: "mixed.mp4",
})
```

`bed` loops or trims a music file under a finished video. The fade starts
`Duration` minus the fade, two seconds by default, and reaches silence at
that known end. Film audio that stops early is padded with silence to
`Duration`, so the fade is not cut off at the audio stream. The video stream
is copied. The bed is gained on its own chain, and the mix does not
normalise, so the film's audio stays at its own level. `Duration` is the
length the caller already computed. The mix does not probe the file.


### Render a still plus audio to video

```go
err := waveform.Render(ctx, tools, waveform.Config{}, "still.png", "tone.wav", "out.mkv")
```

`waveform` renders one still and one audio file into a video with the waveform drawn over the
still. The default frame is 1920 by 1080. The still scales to fit and pads out to the exact
frame, so another aspect ratio keeps its shape rather than stretching. The audio stream copies
into the output and never passes an encoder. Pin ffmpeg 9.0.1 for this package, as the Install
section says. Every render carries the caller context, so a cancelled render stops the child.

### Read a clip's length without ffprobe

```go
d, err := duration.Read(clip)
```

`duration` reads a WAV from its fmt and data chunks, and an MP3 from its
frame headers. A Xing or Info count is trimmed by the encoder delay and tail
padding when a LAME, Lavf, or Lavc tag carries them, which is the playable
length. `ffmpeg.Duration` stays the measurement when ffprobe is installed.

### Assemble a captioned still film

```go
length, err := film.Render(ctx, tools, film.Config{
    FontFile: "Face.ttf",
    EndTitle: "The end",
}, film.Input{
    Title: "A story",
    Output: "film.mp4",
    Pages: []film.Page{{
        ImagePath: "page.png",
        Text:      "The gate opens.",
        AudioPath: "page.mp3",
        Duration:  clip,
    }},
})
```

`film` builds a title card, one segment per page, and an end card, then joins
them with a stream copy. Every segment is 1080 by 1620. The page caption is
wrapped in Go and burned in from a text file, which is separate from the
word-timed cues in `caption`. A narrated page is held for the duration the
caller measured. A silent page is held for `film.SilentHold`. `Render` returns
that sum and does not probe the file. `film.Total` is the same sum without
rendering, which is what a later mix anchors a fade to.

`film.Page.N` is only the number named in an error. Image and narration bytes
are staged by the page's position, so two pages may share an N.

The caller is trusted. `Render` uses the ffmpeg binary and the font, image,
audio, work, and output paths it is given. It checks that a path exists, and
it does not authorize it or confine the process. Quoting a path keeps the
filter syntax intact. It is not an access check. `Concat` passes the caller's
segment paths through with `-safe 0`. An integration that accepts untrusted
jobs keeps the binary and those paths under its own policy, and runs ffmpeg
where the filesystem and the network are already limited.

The finished file replaces `Output` by a rename. A copy onto another
filesystem is written beside `Output` and renamed only when the copy and its
sync have succeeded, so a failed or cancelled publish leaves the previous
file in place. Renders that name the same output are not queued. The last
successful rename is the file a reader sees.

### Assemble an illustrated PDF

```go
var pdf bytes.Buffer
err := book.Write(ctx, &pdf, book.Config{
    FontDir:  "fonts",
    FontFile: "Face.ttf",
}, []book.Page{{
    Image:     png,
    ImageType: "png",
    Caption:   "The gate opens.",
}})
```

`book` draws one sheet per page: the image fitted inside the margins, and the
caption under it. The face is a file name inside `FontDir`, so a caption cannot
point the loader at an arbitrary path. Image-only pages need no font. A caption
taller than the page, or one that leaves no room for the image, is refused, and
so is a page with neither an image nor a caption. Caption height is measured in
runes, so a non-ASCII caption is not accepted when it would run past the margin.
The PDF library does not shape complex scripts. `Write` returns an error,
including when the PDF library panics, and a cancelled context writes nothing.

### Bound a paid session with a lease

```go
manager, err := lease.New(lease.Config{Quota: quota, Meter: meter, Store: store, Cap: time.Hour})
opened, err := manager.Open(ctx, "team-a", cost.USD(0.10), "")
closed, err := manager.Close(ctx, opened.ID, cost.USD(0.12))
reconciled, err := manager.Reconcile(ctx, opened.ID, cost.USD(0.15))
```

`lease` runs paid sessions that last minutes rather than one call. `Open` counts the lease
against a quota and against a budget through the paid call seam, and it carries a time cap that
expires on its own as a row comparison against the stored deadline. A caller supplied reason
refuses new leases at once, which pairs with `flag` without importing it. `Close` settles the
reported price through the same seam. `Reconcile` applies the provider reported price as the
truth and keeps both numbers on the record. A dead process leaves its lease behind, and a later
call reclaims the slot once the cap has passed. `lease/sqlitestore` owns its namespaced
migration, like every other store here. `lease/sqlitestore.Store.ForgetOwner` removes an
owner's closed and expired leases after its live leases finish.

### Ship events to a remote sink

```go
db, err := sqlite.Open(ctx, sqlite.Config{Path: "app.db"})
store, err := outboxsql.Open(ctx, outboxsql.Config{DB: db})
box, err := outbox.Open(ctx, outbox.Config{Store: store, Sink: sink})

entry, err := box.Add(ctx, payload)
go box.Loop(ctx)
```

`outbox` writes each event to SQLite before `Add` returns, so a crash between the write and the
next delivery pass loses nothing. `Flush` hands the pending entries to the sink in insertion
order, one batch at a time, and retires a batch only after `Deliver` returned nil for all of it.
A batch the sink refuses ends the pass, so no later batch overtakes it, and each entry in it
records one failure.

Delivery is at-least-once from the outbox side. A crash after the sink accepted a batch but
before it was retired replays that batch, and so does a retirement the store could not write. A
sink that must not see a repeat checks `entry.ID`, which `Add` assigns and which never changes
across replays, and drops an id it has served. At-most-once is a sink decision, and the stable
id is everything the sink needs to make it.

An entry that exhausts `MaxAttempts` attempts stays stored with its failure count, and
`Exhausted` reports it, so a sink that never accepts one entry is visible instead of silent.
Batch size, pass interval, attempt cap and the retry waits come from `Config`. The zero value
works: a hundred-entry batch, a pass every second, ten attempts, and a retry wait that starts
at five seconds and doubles up to a minute. `Loop` runs a pass on every interval until
its context is done, and backs off on the same curve after a failed pass. `outbox/sqlitestore`
owns its namespaced migration, like every other store here.

### Configure with a file that holds no secret value

Settings sit inline in one TOML file. A secret is a reference that names its source and its
locator. A value never goes in the file, so the file stays safe to keep in a repository.

```toml
[render]
model = "some-model-id"
max_seconds = 1200

[secrets.provider_api_key]
source = "env_file"
path = "/etc/app/env"
var = "PROVIDER_API_KEY"
read = "at_use"
```

Each source reads the locator keys it needs:

| Source | Locator keys | Reads |
|---|---|---|
| `env` | `var` | One exported variable |
| `env_file` | `path`, `var` | One entry in a root-owned env file |
| `file` | `path` | One file whose whole content is the value |
| `dir` | `path`, `name` | One entry in a credential directory |
| `command` | `command`, `args` | One program's standard output |

Load the file through the shipped sources, then read each secret with a deliberate call:

```go
var settings appSettings
reg := config.NewRegistry()
if err := source.RegisterDefaults(reg, source.Config{}); err != nil {
	return err
}
plan, err := config.Load(ctx, &settings, config.Config{Path: "app.toml", Registry: reg})
if err != nil {
	return err
}
key, err := settings.Secrets.ProviderAPIKey.Reveal()
if err != nil {
	return err
}
fmt.Println(plan)
```

`Load` fills defaults first, then the file, then environment overrides for plain settings, then
explicit flags. `Reveal` returns the value for one secret. `read = "at_boot"` resolves once at
load, and `read = "at_use"` resolves on each call so a rotated key takes effect with no restart.
The plan prints one line per key with its source and locator. No line carries a value. A secrets
file that group or other can read stops the load and names its path and mode.

### Fetch a link a user supplied

```go
resp, err := fetch.Get(ctx, link, fetch.Config{ContentTypes: []string{"text/html"}})
if err != nil {
	var fetchErr *fetch.Error
	if errors.As(err, &fetchErr) {
		wire.WriteError(w, http.StatusBadRequest, fetchErr.Code, fetchErr.Message, nil)
	}
	return err
}
title, image := fetch.Meta(resp)
```

`fetch.Get` judges a link on the address it dials, not on the name it carries. The dialler
resolves the name, and the control hook refuses loopback, private, link-local and unique-local
ranges, the carrier NAT range, multicast, and the cloud metadata addresses before a packet
leaves. A link whose name looks public but resolves inside is refused, which is what a DNS
rebinding attack cannot get past. Every redirect hop dials again, so every hop is judged again.

Schemes are https, or http beside it when `Config.AllowHTTP` says so. Ports are 80 and 443
unless `Config.Ports` names others. `Config.MaxRedirects` caps the hops at 5. `Config.MaxBytes`
caps the body at 10 MiB and refuses the whole fetch rather than truncating it. `Config.Timeout`
and `Config.HeaderTimeout` cap the total time and one hop's wait for headers.
`Config.ContentTypes` is an allowlist checked against the Content-Type header and against the
sniffed bytes, so a page that lies about its type is refused.

Every refusal carries a stable code on `*fetch.Error`, such as `fetch_blocked_address`,
`fetch_too_large` and `fetch_bad_type`, ready to be copied into the `wire` envelope.
`fetch.Meta` reads the open graph title and image, falling back to the twitter card image. A
relative image address resolves against the page's final URL, so the image is fetched back
through `Get` and meets the same policy. `Config.Classifier` replaces the address policy where a
caller has judged its own addresses, which is also how tests reach a server on loopback. The
package keeps no cookies and retries nothing, so a caller who wants a wait between attempts wraps
`Get` in `throttle`.

### One error shape, everywhere

```go
wire.WriteError(w, http.StatusTooManyRequests, "rate_limited", "too many requests", detail)
```

```json
{"error":{"code":"rate_limited","message":"too many requests","detail":{"retry_after_seconds":3}}}
```

Clients branch on `code`, never on `message`. The same package writes and reads the event frames
that `stream` and `job` publish, so a browser client and the server agree on one shape.

## Endpoints

Every route below is an `http.Handler` value the app mounts on its own mux.
Gate refusals, upload failures, job terminal embeds, and direct app calls share the `wire` envelope, and clients branch on its `code`.
Mediastore answers with plain `http.NotFound` and `http.Error` bodies for 404 unknown or refused, 405, and 500, never the envelope.
ServeTopic writes SSE frames, not envelope JSON.

### Guarded routes with gate

Entry points: `gate.New`, `Gate.Protect`, `Gate.ProtectFunc`.

`Protect` wraps any handler with one rule. It carries no method or path of its own. The app names
the rule and mounts the wrapped handler where the route lives. A request passes when it carries
the shared passcode and both buckets hold a token.

```go
guarded, err := g.Protect(gate.Rule{
	Name:      "render",
	PerClient: gate.Limit{Burst: 3, Every: time.Hour},
	Global:    gate.Limit{Burst: 100, Every: time.Hour},
}, renderHandler)
mux.Handle("POST /api/render", guarded)
```

Refusals answer with the `wire` envelope and take no token from either bucket. A missing or wrong
passcode answers 403 with code `passcode_required`. The passcode arrives in the `X-Passcode`
header or the `passcode` cookie when the config leaves the names at defaults. An empty bucket
answers 429 with code `rate_limited` and a `retry_after_seconds` detail, mirrored in the
`Retry-After` header.

### Job progress over server-sent events

Entry points: `stream.New`, `Broker.Subscribe`, `Broker.Publish`, `Broker.ServeTopic`, `Broker.ServeTopicSnapshot`,
`job.Topic`, `job.Open`, `Runner.Start`, `Runner.StartKind`, `Runner.Result`, `Runner.Cancel`,
`wire.SetEventHeaders`, `wire.WriteEvent`, `wire.ReadEvent`.

The app exposes one stream route per job. The app chooses the path below as its convention, and it matches the stream example.
The app mounts it wherever its jobs live:

```go
mux.HandleFunc("GET /jobs/{id}/events", func(w http.ResponseWriter, r *http.Request) {
	broker.ServeTopic(w, r, job.Topic(r.PathValue("id")))
})
```

`GET` opens a `text/event-stream` response with `Cache-Control: no-store`. `ServeTopic`
subscribes to the job topic and writes one frame per published event until the client goes away
or the subscription ends. ServeTopic writes SSE frames, not envelope JSON. A quiet connection
sends a `: ping` comment on each heartbeat so a proxy keeps it open. The request has no body and
no auth of its own. Wrap the route with `Protect` when the stream should draw from the same rate
limit buckets as the work.

Event names travel in each frame: `progress` while work runs, then one terminal of `done`,
`error`, `cancelled`, or `interrupted`. Payload shapes share the job id:

```json
{"job_id":"abc","stage":"encode","current":2,"total":5}
{"job_id":"abc","status":"done"}
{"job_id":"abc","status":"error","error":{"error":{"code":"job_failed","message":"encode failed"}}}
```

An `error` terminal embeds the same envelope body a failed response carries, so one parser reads
both. The broker retains the terminal event for the bound in `stream.Config.Retain`, one minute at defaults, so a subscriber that joins within retention still receives it. A subscriber that joins after expiry gets live events only. `ServeTopic` also replays frames after a `Last-Event-ID` that is still in the topic ring. A cursor that is the retained terminal closes the response. The client
subscribes first, then calls `Runner.Result` for the stored state, then drops a duplicate on the
job id. A `Result` read for an unknown id fails with `job: unknown id` rather than a frame.
`Store.Delete` removes a finished job and its whole attempt chain. `Store.PruneFinished` removes
terminal chains older than a supplied time and leaves active chains alone.

### Private and public media with mediastore

Entry points: `mediastore.Open`, `Store.Persist`, `Store.PersistWithID`, `Store.Adopt`, `Store.Open`,
`Store.TempCopy`, `Store.Delete`, `Store.ServeHTTP`, `Store.NewSweeper`, `Store.Snapshot`,
`Store.Restore`.

`Store` is the handler. The app registers it at one route:

```go
mux.Handle("GET /media/{id}", store)
```

`GET` and `HEAD` serve one blob. Other methods answer 405 with `Allow: GET, HEAD`. The response
carries the stored content type verbatim and an `ETag` built from the blob id. `http.ServeContent`
does the range work, so a `Range` request answers 206 with the requested bytes and a matching
`If-None-Match` answers 304. `HEAD` sends headers and no body.

A public blob answers with `Cache-Control: public, max-age=31536000, immutable` because its id
names its bytes for good. A private blob answers with `Cache-Control: private, no-store` and only
when `Config.Authorize` allows the live request. A refusal answers 404, the same shape as an
unknown or malformed id, so the response never confirms a private blob exists. A metadata row
whose file has vanished also answers 404 while the server logs the fault. A lookup that fails for
another reason answers 500. These answers use plain `http.NotFound` and `http.Error` bodies, never the `wire` envelope.

The blob bytes sit behind the `mediastore.Backend` interface, with open, write, delete and list
operations. The interface carries no directory and no rename, and a backend ages its objects by
its own modification time. The disk store is the built-in implementation. It fsyncs each blob and
its directory entry before the metadata row is written, so the acknowledged bytes survive a power
cut. Every backend owns the durability of the bytes it accepts, and the store always writes the
row after the backend returns. A backend that needs a client library lives in its own subpackage,
so an app that keeps blobs on disk never compiles that client.

`Store.Open` returns a stored blob's bytes and its row to a caller that holds the store as a
library. It checks neither visibility nor an authorizer, because that caller is inside the
process and owns the decision. The reader it returns supports `Seek`, and the caller closes it.
`Store.TempCopy` copies a stored blob into a fresh temporary file and returns a remove function
the caller must call. The ffmpeg-based packages take file paths, so stored media reaches them
through this helper.

`Store.Adopt` records a row for bytes that already sit in the backend under an id the caller
holds, after the stored object verified against the size and digest the caller names. It streams
the object once, counting and hashing as it reads, and writes the row only after both checks
pass. A size or digest that disagrees refuses, an id with no bytes refuses, and an id the index
already holds refuses, so nothing becomes reachable until the call returns nil. It is the
completion half of a direct upload, where the client sent the bytes to the backend itself and
this call is what first makes them servable.

### Blob bytes in an S3-compatible store with mediastore/s3

Entry points: `s3.Open`, `Backend.PresignGet`, `Backend.PresignPut`, `Backend.StartUpload`,
`Backend.PresignPart`, `Backend.CompleteUpload`, `Backend.AbortUpload`.

`s3.Open` takes an `s3.Config` with the endpoint, one bucket the backend owns alone, the signing
region, the credential pair, the presign expiry, and whether the service wants the bucket in the
URL path. The credential is injected, resolved by the app through its own settings, and the
package reads no environment. The secret signs requests and presigned URLs, and it appears in no
log line and no error string the package writes. The client is the Go SDK for the S3 REST
dialect, chosen for its generated one-to-one match with that dialect and its native signed-read
presigning, and it sits behind this one subpackage.

The backend is installed through `mediastore.Config.Backend`:

```go
backend, err := s3.Open(ctx, s3.Config{
	Endpoint:      "https://objects.example.internal",
	Bucket:        "media",
	Region:        "eu-test-1",
	AccessKey:     accessKey,
	SecretKey:     secretKey,
	PresignExpiry: 15 * time.Minute,
	PathStyle:     true,
})
store, err := mediastore.Open(ctx, mediastore.Config{Index: index, Backend: backend})
```

The bucket holds every object at its root named by its blob id, so the listing the orphan sweep
consumes is the whole bucket. The sweep ages an object with no row by the service's modification
time. A persist puts the object first and writes the row after the put is acknowledged, which
keeps the bytes-before-row order over this backend, and what the service promises past that
acknowledgement is the storage's own durability.

A private blob is served by redirect to a presigned GET. The app authorizes the request the same
way it would for the handler, then asks the backend for a short-lived URL and answers with a
redirect:

```go
url, err := backend.PresignGet(r.Context(), id)
http.Redirect(w, r, url, http.StatusFound)
```

The URL carries an expiry from `s3.Config` and a signature the service verifies, and it reads as
a missing object once it expires. A deployment that cannot redirect serves through the store
handler instead. That proxy mode streams and seeks through the backend, so Range requests answer
206 with exactly the requested bytes, as they do on disk.

### Direct uploads with mediastore/s3

A browser that uploads a large file can put its bytes straight into the bucket instead of through
the app process. The URL issuer, the multipart calls and the error codes are all on the concrete
backend type, and every one of them is opt-in: a presigned write skips the gate, the rate limit
and the size checks a proxied upload passes, so issuing a URL is an act the app takes for one
route of its own, after its own authorizer has passed. Nothing in Keel issues one on its own. The
store handler streams through the backend and the resumable upload handler stays behind its own
checks, so a deployment that never calls the issuer never has the path.

`PresignPut` takes the blob id, the content type, the exact size the client declared, and the
digest of the client's bytes. The declared size and type sign as request headers, so the
bucket itself refuses a PUT of any other length or shape, and a route applies its own byte cap to
the declared size before it calls. The digest signs as the dialect's checksum
header, so the service refuses bytes of any other shape before they land:

```go
put, err := backend.PresignPut(ctx, s3.PresignPutInput{
	BlobID:      id,
	ContentType: "video/mp4",
	SizeBytes:   declared,
	SHA256:      declaredDigest,
})
// put.URL and put.Headers go to the client, put.Expires is the
// instant the service closes the URL.
```

The client sends the returned headers verbatim and the URL carries the signature, so the app
process never touches the bytes. The pinned digest holds for the URL's whole life, so a URL that
outlives its completion can put the verified bytes again and no others. The bucket refuses a
same-size body of any other shape as a bad digest, so the store never serves bytes completion did
not verify. Completion runs through `Store.Adopt`, which never trusts the bucket's own accounting: it streams the stored object once, checks the size and the digest
against what the upload declared, and writes the metadata row only after both pass. A completion
that arrives before the bytes refuses, a completion that fails a check refuses and records
nothing, and an id the index already holds refuses, so nothing is reachable until completion
succeeds. The bytes precede the row because the service acknowledged the client's put before
completion was ever called, which is the same promise a persist through this backend makes. A
row write that fails leaves the bytes unreachable, and the orphan sweep ages them out by the
service's modification time, as it ages every object with no row.

A file too large for one PUT runs as a multipart session. The app plans the parts, records the
session in its own database, and drives four calls:

- `StartUpload` opens the upload in the bucket and returns the service's upload id.
- `PresignPart` returns a URL for one part, with that part's length signed into it. The part
number and the upload id travel inside the URL, so a URL moved to another part reads as tampered.
Every part before the last carries at least the dialect's minimum, `s3.MinPartSize`, which the
service checks when the parts assemble, so a plan under the floor refuses at completion.
- `CompleteUpload` assembles the planned parts from the service's own listing and refuses with
`s3.ErrIncomplete` while a part is still missing. A completion that already ran through reports
`s3.ErrNoSuchUpload`, and the caller's next stop is recording the object.
- `AbortUpload` discards every part and reads an upload the service no longer holds as already
aborted, so a sweep and a retry can both run without asking twice.

The assembled object completes through `Store.Adopt` exactly as a single PUT does.

Session records live in `mediastore/s3/sqlitestore`, one table under the shared migration runner,
never in the bucket, because the bucket's record names the parts and nothing else. Entry points:
`sqlitestore.Open`, `Store.Create`, `Store.Get`, `Store.Delete`, `Store.Expired`, `Store.Sweep`.
A session carries the blob id, the upload id, the part plan, and the metadata completion hands to
`Store.Adopt`, which is the only state a restart or a sweep reads. `Sweep` abandons what the
client left behind: it aborts every session recorded older than the bound, which discards its
parts in the bucket, and deletes the row once the abort went through. A row whose abort failed
stays for the next pass, because removing it would orphan parts the service still holds. An
upload the service no longer holds aborts as done, so a session a completion left behind reads
the same as one the abort closed.

Sweep ownership has two halves. Abandoned multipart sessions belong to the session sweep, which
owns both the row and the parts, because the abort is what discards the parts. Never-completed
objects belong to the store's orphan sweep: the bytes of a direct PUT that was never completed,
and of a completion whose row write failed, age out by the service's modification time like every
object with no row.

Refusals are written in the shared `wire` envelope by the routes the app mounts, and the codes
are exported constants so clients branch on them: `CodeInvalidRequest`, `CodeNotFound`,
`CodeConflict`, `CodeUnsupportedType`, `CodeSizeMismatch`, `CodeHashMismatch`,
`CodeIncomplete` and `CodeStorageError`. The size and digest codes answer completion's
`mediastore.ErrSizeMismatch` and `mediastore.ErrDigestMismatch`, and the incomplete code answers
`s3.ErrIncomplete`.

The secret signs every presigned URL and appears in no part of one, in no log line and no error
string the package writes. The access key id rides in the credential parameter the signing
dialect places in every URL, which is how the service finds the signer.

### Resumable uploads with upload

Entry points: `upload.New`, `Handler.Mount`, `Handler.ServeHTTP`, `Handler.Start`,
`Handler.Sweep`, `Handler.Close`.

`Mount` registers the handler on a mux under its base path, `/uploads` by default. All four
routes share the `wire` envelope on failure, and clients branch on its code. The JSON shapes stay small:
state answers echo the upload, and completion answers with the stored id and digest.

- `POST {base}` opens an upload. The request body is JSON with `owner`, `content_type`, optional
`group`, optional `visibility` of `private` or `public`, optional `size_bytes`, and optional
`chunk_size`. It answers 201 with the upload state: `id`, `owner`, `content_type`,
`visibility`, `chunk_size`, `stored_bytes`, `received`, `missing`, and `expires_at`. The state adds `size_bytes` and `chunk_count` when the open declared a size. A bad field
answers 400 with code `invalid_request` and the field name. An upload or owner over its byte limit
answers 413 with code `limit_exceeded` and the limit name.
- `PUT {base}/{id}/chunks/{n}` stores chunk `n`. The chunk bytes are the body and
`X-Chunk-SHA256` carries the hex digest of those bytes. Chunks may arrive in any order. A repeat
of a stored index with the same digest is accepted. It answers 200 with the upload state. A
missing digest, a bad index, an oversize or empty body, or a body past the declared length answers
400 with code `invalid_request`. A digest that does not match the bytes answers 409 with code
`chunk_mismatch` and both digests. An unknown or expired id answers 404 with code `not_found`.
A chunk past either byte limit answers 413 with code `limit_exceeded`.
- `GET {base}/{id}` reports the upload state with a 200 and the same body an open returns. An
unknown or expired id answers 404 with code `not_found`.
- `POST {base}/{id}/complete` assembles the chunks in order, checks the whole-file digest, and
stores the bytes under the upload id. The request body is JSON with `sha256`. It answers 201 with
`id`, `owner`, `content_type`, `visibility`, `size_bytes`, and `sha256`. Missing chunks answer
409 with code `incomplete` and the missing indices. A digest that does not match the assembled
bytes answers 409 with code `hash_mismatch` and both digests. A content type the store refuses
answers 415 with code `unsupported_type`.

A wrong method on a known route answers 405 with code `invalid_request` and names the allowed method. Clients must branch on status plus code for method errors. An unknown path under
the base answers 404 with code `not_found`.

### The shared error envelope with wire

Entry points: `wire.WriteError`, `wire.WriteEvent`, `wire.WriteHeartbeat`,
`wire.SetEventHeaders`, `wire.ReadEvent`, `wire.NewErrorEvent`.

`WriteError` writes every non-2xx JSON response in the same shape:

```json
{"error":{"code":"rate_limited","message":"too many requests","detail":{"retry_after_seconds":3}}}
```

It sets `Content-Type: application/json` and `Cache-Control: no-store` on every response. A 429
also sets `Retry-After` from the `retry_after_seconds` member of the detail, rounded up with a
floor of 1, so header and body never disagree. `gate` refusals, `upload` failures, job terminal embeds, and any app
route that calls it directly all share this body.

## Examples

Every package carries a runnable example that shows its common case.

```bash
go test -run Example -v ./...
```

## Versioning

Keel is on v0. Each release freezes the exported API in a pair of records under `api/`.
`api/vX.Y.Z.txt` is a readable `go doc -all` transcript, and `api/vX.Y.Z.export` is the binary
baseline apidiff compares against. Both are taken on `linux/amd64`. Between releases the records
do not move, and a check fails on any change to them. Ordinary work never touches `api/`, so
new packages and new exports join a record at the next release.

A release is the only writer. It adds exactly one pair for its version, and that version must
be strictly newer than every record already there. `tools/freeze.sh vX.Y.Z` writes the pair,
stages it, and runs the gate. A patch release may only add to the surface. While the module is
on v0, a minor release may break it. Once v1 lands, a breaking change needs a major version.

## Development

```bash
./tools/check.sh
```

That runs all fourteen checks, with the Go version `go.mod` names. Five of them walk the dependency edges, keeping SQLite
and its driver chain, the TOML parser, the PDF library and the object storage client inside their packages.
The rest cover formatting, vet, staticcheck, a `CGO_ENABLED=0` build, the race-enabled tests, the two
content scans, the convention checker and the frozen-API diff. It needs
`ffmpeg` and `ffprobe` on `PATH` for the media tests. The Packages table is verified against
`go list` package for package at every landing, so the table and the module cannot drift.

`sandbox/boxlite` is its own module, so that script does not compile it. `./tools/boxlite.sh` fetches
its native library against a pinned digest and runs vet, staticcheck, the convention checker and the
tests there. It needs `linux/amd64` and a usable `/dev/kvm`. The module has its own tags, in the form
`sandbox/boxlite/vX.Y.Z`, and no record under `api/`.

The checks run on your machine through two git hooks. Turn them on once per clone:

```bash
git config core.hooksPath .githooks
```

The pre-commit hook runs `./tools/check.sh --quick`, which covers formatting and the content scans.
The pre-push hook runs every check on the commit you push. It adds
`./tools/boxlite.sh` when the push changes that module. CI runs the quick checks on an ordinary
pull request. It builds and tests only on a pull request from a `release-*` branch, or when started
by hand.

## License

Apache-2.0. See [LICENSE](LICENSE).
