# Changelog

## 0.5.6

### Fixes

- fix a silent speaker when an iPhone reconnects after a long break and shows music as playing (#20, #21)

## 0.5.5

### Fixes

- stay connected when you skip a track in apps that end the stream between songs, such as YouTube Music; the iPhone no longer drops the speaker (#17)
- show the right title and cover from the first song and after a skip, including covers that arrive after playback starts (#16)
- stop showing the previous session's track when a new session starts (#16)
- on Linux, announce speakers only on the LAN and not on Docker or Home Assistant container interfaces, which could rename them with a "(2)" suffix (#17)
- on macOS, keep speakers available instead of dropping them 10 minutes after startup (#18, #19)

### Known limits

- when a song ends by itself, a Cast display keeps the previous title and cover until you skip or seek (#16)

## 0.5.4

### Security

- update the libraries that handle pairing and JSON messages to fix known vulnerabilities

### Fixes

- send Cast the latest title and artwork after a skip, including changes that arrive while the next track buffers (#16)
- keep track updates pending when Cast reports the queue item late, so an automatic track change can update the display without restarting playback (#16)
- keep shared cover art across tracks on the same album and clear it when the album changes (#16)
- restore idle speakers on macOS when Bonjour drops their registrations
- preserve dots and backslashes in Linux speaker names and restart discovery if the browser disconnects

### Build

- building from source requires Rust 1.100.1 or newer

## 0.5.3

- Fix: **a speaker stops as soon as the iPhone ends the stream** (switching AirPlay to the iPhone or another speaker, deselecting the last speaker of a group, or stopping playback). PlayOnAir never actually sent Cast STOP, so the speaker played out its read-ahead for about 12 seconds.

## 0.5.2

- **While a speaker is in Apple Home, the Home app owns its AirPlay name.** Adding a speaker to Home keeps the name it had, and renaming the Chromecast in Google Home no longer changes it while it is in Home: rename it in the Home app. Removing it from Home hands the name back to Google Home or the configured rename. Speakers added to Home under 0.5.1 keep their current name.
- The log records when a Chromecast is renamed in Google Home, and which name AirPlay keeps.

## 0.5.1

- **Renaming a speaker in the Apple Home app renames its AirPlay speaker**, so the AirPlay picker shows the name you gave it. The Home name wins over a configured rename; removing the speaker from Home brings back the Cast or configured name.
- Images are published only with a GitHub release: `latest` is the latest release instead of the latest build from `main`, and `sha-*` tags are no longer pushed.
- Building from source needs Rust 1.99.1 or newer.

## 0.5.0

- **Add PlayOnAir speakers to the Apple Home app**, assign them to rooms, and play to them with Siri. Adding a speaker used to fail with "Unable to Add Accessory": PlayOnAir did not answer the Home app's pairing requests. Contributed by @mkrajinovic (#14).
- **Speakers keep their AirPlay identity across restarts and updates**, so Home keeps them. Each speaker's pairing key and the controllers Home registers are saved in a state directory: the app's private `/data` on Home Assistant (included in backups), `/data` in the Docker image (mount a volume), and for the binary `--state-dir`, `$PLAY_ON_AIR_STATE_DIR`, or `~/.local/state/play-on-air` on Linux and `~/Library/Application Support/play-on-air` on macOS.
- Security: Cast certificate checks could accept distrusted intermediate certificates (rustls-webpki, RUSTSEC-2026-0382); tokio I/O safety fix (RUSTSEC-2026-0386).
- Discovery on Home Assistant and Linux (mdns-sd 0.21): outgoing mDNS packets stay within a standard 1500-byte network instead of allowing jumbo-sized ones, the mDNS daemon no longer deadlocks under event load, and record lifetimes count time the host spent asleep.

## 0.4.3

- Fix: **skipping tracks no longer leaves a 10 s gap.** After a skip the Cast speaker was re-LOADed as soon as the new track's first audio arrived, often with under a second queued; a Nest speaker then plays half a second, runs dry and buffers about 10 s. Meanwhile the old stream kept handing the new track's audio to the speaker's stale, paused media, so the queue shrank with every skip. This was worst when PlayOnAir cannot open the AirPlay clock ports (for example in Docker next to another PTP user). Each skip now ends the old stream, and every Cast load waits until about 6 s of audio is queued (at most 6 s). From an iPhone a skip starts in about half a second.

## 0.4.2

- Fix: **digital silence no longer stalls a Cast speaker.** FLAC coded a silent stretch in a few bytes per second, and a Cast speaker waits for about 32 KB before it plays, so a silent intro or more than about 8 s of silence in a track (a silent tail, a hidden track, an app streaming silence) left it buffering. PlayOnAir then re-LOADed it, could switch the speaker to WAV until restart, and the music came back late. Silence now streams at about 100 kbit/s; the audio is unchanged.

## 0.4.1

- **Reverts 0.4.0: playback is identical to 0.3.0.** The timed start in 0.4.0 replaced the 8 s burst on every Cast load for Nest Audio and Google Nest Mini, which made skips and seeks slow again, and it gave nothing to Google-only or Apple-only groups. Every speaker is back on the 0.3.0 path.
- Group PlayOnAir speakers only with other PlayOnAir speakers, or Apple speakers only with Apple speakers: a group that mixes them plays out of sync.

## 0.4.0

- **Nest Audio and Google Nest Mini play in step with HomePods and other AirPlay 2 speakers** selected in the same AirPlay group: the speaker loads paused, starts at the AirPlay presentation time, and a once-a-second loop drops or repeats single samples to hold it there. Measured within about 3 ms of an Apple receiver. A synced speaker joins about 1 s after the others (it skips that audio). Other Cast models, Google Home speaker groups, and several PlayOnAir speakers selected together keep the previous timing.
- **Playout follows the AirPlay clock continuously**: every packet is re-mapped through the locked PTP timeline instead of the offset taken when playback started.
- Fix: a Mac in the AirPlay group no longer forces the unlocked timing fallback. The Mac sends PTP from a temporary IPv6 address the iPhone does not list as a peer; timelines now match by the clock identity the sender names.

## 0.3.0

- **Picking several PlayOnAir speakers on the iPhone plays them in sync**: the first speaker loads and the others join its Cast session through Google's multizone, so Google keeps them aligned. Volume stays per speaker; removing any speaker keeps the rest playing.
- **Playback follows the iPhone's clock**: buffered audio is timed from the sender's anchor over PTP instead of arrival time, and early audio is held with TCP back-pressure instead of dropped. Fixes long sessions that dropped audio and ended with "terminal media stall".
- **Skip, seek and resume start in well under a second**: each Cast load bursts 8 s of queued audio, so the Nest Audio no longer buffers 6–11 s after a skip. Pause reaches Cast in about 0.1 s.
- **Two-way control on single speakers**: play/pause and volume changed on the speaker or in the Google Home app reach the iPhone (speaker groups follow the iPhone only); track title, artist, album and artwork are sent to Cast.
- **Volume curve matches the iPhone slider**: the bottom of the slider is silent and the middle is half volume.
- Fix: Cast TVs with X.509 v1 certificates (for example Samsung The Frame) connect and are advertised.
- Fix: Chromecasts with only an IPv6 address work; speakers that share a name get stable, distinct AirPlay names.
- Google Home speaker groups play as one AirPlay speaker; their volume slider scales the member speakers and keeps their balance, including after switching to the group from a single speaker mid-song.
- Temporary Google speaker groups no longer show up as extra AirPlay speakers; groups made in the Google Home app still do.
- AirPlay 1 is removed; PlayOnAir is AirPlay 2 only.

## 0.2.3

- Fix: Cast LOAD no longer leaves an active media session after the caller times out (late success is abandoned and stopped).
- Fix: AirPlay pause cancels in-flight Cast re-LOAD recovery; resume no longer fires PLAY while a re-LOAD is in flight.
- Fix: buffered AirPlay map flush/re-anchor no longer drops thousands of packets on RTP timeline jumps.
- Fix: devices with permanent Cast TLS failures (for example some TVs reporting UnsupportedCertVersion) are not advertised as AirPlay sinks and are not reconnect-hammered.
- Logging: quieter false PTP bind warnings; clearer first-time Cast reachability wording.

## 0.2.2

- AirPlay devices advertise a neutral `PlayOnAir1,1` model, so the iOS picker shows a speaker icon instead of an Apple TV.
- macOS: when the Local Network permission is denied (discovery works but every Cast connection fails with "No route to host"), one clear error names the fix; the README documents the permission.

## 0.2.1

- Fix: tearing down a stale AirPlay control connection no longer kills the active audio session (music died seconds after starting on 0.2.0).
- Fix: Nest devices no longer vanish from the AirPlay picker for ~44 s on spurious mDNS removals; on Linux a device leaves only when stale **and** its Cast control plane is unreachable.
- Fix: warm Cast connections no longer churn on a 30 s watchdog while idle (drain reads are bounded to their short timeout).

## 0.2.0

- **FLAC to Cast by default**: lossless FLAC over a live chunked stream (`streamType` LIVE). Devices that reject FLAC fall back to WAV automatically.
- **~2 s playback cushion**: silence preroll fills the Cast buffer at start and a maintained lead keeps it there, so brief Wi-Fi or sender hiccups no longer pause playback; the cushion self-heals after stalls.
- iPhone pause, resume, and track-skip flush arrive as real AirPlay 2 events: Cast pauses promptly, resume after a long pause rejoins live instead of replaying stale audio, and skips re-load for a fast track change.
- Mixed 44.1/48 kHz queues no longer kill the session on track boundaries (format changes rebuild the stream in place).
- Cast control recovers instead of disconnecting: reconnects with backoff, a single failed heartbeat no longer kicks the iPhone, media errors and stuck buffering re-load the stream, and a stall watchdog restarts a dead pull.
- Discovery blips no longer tear down live playback (debounced removal on macOS and Linux, live sessions are guarded); devices that really leave withdraw within minutes instead of 24 h.
- Mac system audio (realtime ALAC): packet reorder and loss concealment keep the clock steady on busy Wi-Fi.
- Playout runs on a monotonic clock, immune to NTP steps on the host.
- One termination signal stops the process cleanly; a second forces exit.
- License notices for the vendored LGPL-3.0 AirPlay stack; macOS CI job covers the platform-specific discovery code.

## 0.1.14

- Stop Cast-PAUSE on PCM idle/underrun (iPhone could keep Streaming while Nest stayed paused forever). Cast PAUSE only on explicit AirPlay FLUSH; PCM again resumes Cast.

## 0.1.13

- Idle Cast PAUSE only after **2.5s** without PCM **and** an empty ring (stops mid-track PAUSE/PLAY thrash on buffered AP2). Explicit pause/FLUSH still pauses promptly.

## 0.1.12

- AirPlay volume UI: report Cast/Nest level on `GET_PARAMETER` (no hardcoded 100%); seed from warm Cast and after LOAD. Still preserve device volume on stream start.

## 0.1.11

- After Cast load, ignore stale AirPlay pause events (grace window + ring still has PCM) so re-cast after Hey Google steal is not immediately Cast-PAUSEd into silence.

## 0.1.10

- Hard kick after Cast steal: vendored shairplay aborts live RTSP + AP2 session tasks on `stop()` (iPhone Now Playing actually drops).
- Kick lock: maintain loop cannot re-advertise a speaker mid-kick.
- Honest `ss -K` logging (no false success from column headers).

## 0.1.9

- Kick fix: after Cast steal, call `RaopServer::stop` and force-close live RTSP TCP sockets on the RAOP port (shairplay stop alone left iPhone Now Playing connected). Brief pause before re-advertise.

## 0.1.8

- Cast ownership: probe **media** status (with transport CONNECT), not only receiver apps — Google/YouTube steal is detected when the session goes IDLE interrupted or disappears.
- Ownership kick fires when warm TCP dies mid-bridge as well.
- HA Configuration: rename list to **Optional rename / hide** (`device_overrides`); empty = auto-discover, do not register devices.
- Deploy: docker workflow creates/updates GitHub Release `vX.Y.Z` in lockstep with GHCR; document ship flow in AGENTS.md.

## 0.1.7

- Cast ownership watch: when another Cast app takes the speaker (Assistant, YouTube, native Cast), end the LiveWav bridge and kick AirPlay clients so the phone leaves Now Playing.
- AirPlay supersede logging: new exclusive audio session logs at info when the stack aborts a prior stream (no `max_clients=1`; multi-connection iOS stays supported).

## 0.1.6

- Home Assistant **Configuration** tab: `log_level` and optional `devices` (rename / hide).
- Container entrypoint reads `/data/options.json`, sets `RUST_LOG`, and regenerates `play-on-air.toml` on each start (HA options are the source of truth).
- User docs polish (install, Configuration fields, troubleshooting). Asset guidance for `icon.png` / `logo.png`.

## 0.1.5

- Volume: do not force Cast receiver to 100% on stream start; leave device volume alone.
- LiveWav: stop injecting silence on underrun (was constant Nest Mini cuts); wait for real PCM.
- LiveWav: pace progressive pull so Nest cannot drain the ring faster than AirPlay fills it.
- LiveWav: drop 0.5s silence preroll (Nest was playing it as the start of the track).
- Pause idle window increased to 750ms to avoid PAUSE/PLAY thrash on short gaps.

## 0.1.4

- Pause/resume: detect AirPlay playout idle and issue Cast PAUSE/PLAY (snappier stop).
- Flush: clear ring and pause Cast so Nest does not keep playing stale audio.
- LiveWav underrun: feed silence instead of stalling the HTTP body (Nest Mini hickups).

## 0.1.3

- End Cast bridge only when the **audio** session drops, not on every RTSP
  disconnect (Remote Control teardown was killing multi-speaker after seconds).
- Start one process-global AP2 PTP sink (UDP 319/320) shared by all receivers.

## 0.1.2

- Ignore noisy `mdns-sd` ServiceRemoved events that were withdrawing AirPlay ads
  every few seconds (iOS stayed on Remote Control only and never started audio).
- Device departures still use stale TTL when re-resolve stops.

## 0.1.1

- Linux Chromecast discovery uses in-process mDNS (`mdns-sd`) instead of `avahi-browse`.
  Containers no longer need Avahi D-Bus; host network + multicast is enough.
- Slimmer runtime image (dropped `avahi-utils`).

## 0.1.0

- First Home Assistant OS app packaging for PlayOnAir.
- Multi-arch container image on GHCR (`amd64`, `aarch64`).
- Zero-setup default; optional `play-on-air.toml` on the addon config share for rename/hide.
