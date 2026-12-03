# Discourse Remote Video Transcoder (Protocol v1)

Reference companion service implementing Discourse's open `remote_transcoder` HTTP protocol.

## Architecture

- **Zero storage credentials in the worker:** Discourse sends a presigned GET URL for the input and issues batch presigned PUT URLs (or local authenticated PUT URLs) via `/videos/transcoder/jobs/:token/presign-outputs`.
- **Sandboxed FFmpeg execution:** Runs as an unprivileged user with `-protocol_whitelist file,pipe` so FFmpeg cannot open network sockets.
- **Bounded jobs:** a source larger than Discourse declared, or than `TRANSCODER_MAX_INPUT_BYTES`, is not downloaded, and a job is stopped after `TRANSCODER_JOB_TIMEOUT_SECONDS`.
- **Egress filtering:** the worker only connects to public addresses, checked on the address it connects to and on every redirect, and optionally only to the hosts in `TRANSCODER_ALLOWED_HOSTS`.
- **Gold-plated defaults:**
  - CMAF fMP4 + HLS (`master.m3u8` + `<height>p/index.m3u8` + `init.mp4` + `seg_*.m4s`)
  - Capped ABR ladder (never upscales above source resolution)
  - CRF quality-driven encoding with maxrate/bufsize caps
  - Rotated (portrait phone) and non-square-pixel sources keep the shape they are displayed at
  - HDR (PQ, HLG) tone mapped to BT.709 SDR, in the renditions, poster and storyboard
  - Duration read from the packets when the container doesn't declare it; a source whose duration can't be told is refused
  - Silent-video safe audio handling
  - Smart poster frame (`thumbnail` filter skipping black intro frames)
  - WebVTT scrubbing storyboard + tiled JPEG sprite sheet
  - Optional 720p progressive MP4 fallback (`+faststart`)

## Endpoints

All requests from Discourse carry:
- `X-Discourse-Video-Protocol: v1`
- `X-Discourse-Video-Timestamp: <unix-seconds>`
- `X-Discourse-Video-Signature: hex(HMAC-SHA256(shared_secret, "<timestamp>.<METHOD>\n<path>\n<body>"))`

`TRANSCODER_SHARED_SECRET` is required; the service refuses to start without it and rejects unsigned requests.

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/v1/health` | Capabilities handshake (encoders, queue depth, protocol version) |
| `POST` | `/v1/jobs` | Enqueue async transcode job |
| `GET` | `/v1/jobs/:job_id` | Poll job status (fallback if callback missed) |
| `DELETE` | `/v1/jobs/:job_id` | Cancel active transcode job |

## Running

```bash
TRANSCODER_SHARED_SECRET="change-me" \
TRANSCODER_LISTEN_ADDR=":8090" \
TRANSCODER_MAX_WORKERS=2 \
go run .
```

Then configure a **Remote Transcoder** provider in Discourse at **Admin → Config → Video**.

## Configuration

| Variable | Default | Purpose |
|---|---|---|
| `TRANSCODER_SHARED_SECRET` | *(required)* | Secret shared with the Discourse provider |
| `TRANSCODER_LISTEN_ADDR` | `:8090` | Address to listen on |
| `TRANSCODER_WORK_DIR` | system temp dir | Where sources and outputs are kept while a job runs |
| `TRANSCODER_MAX_WORKERS` | `2` | Jobs transcoded at once |
| `TRANSCODER_MAX_INPUT_BYTES` | `8589934592` (8 GiB) | Largest source a job may download |
| `TRANSCODER_JOB_TIMEOUT_SECONDS` | `7200` | How long a job may run once it has a worker |
| `TRANSCODER_ALLOW_PRIVATE_NETWORKS` | `false` | Set to `true` when Discourse or its file store are on a loopback or private address, as in development |
| `TRANSCODER_ALLOWED_HOSTS` | *(any public host)* | Comma-separated hosts the worker may reach: the forum and its file store |

## Failures

A job that fails tells Discourse why in `error_code`:

| Code | Meaning |
|---|---|
| `input_too_large` | The source is larger than declared or than `TRANSCODER_MAX_INPUT_BYTES` |
| `duration_unknown` | The source's duration could not be told, so limits could not be applied |
| `timed_out` | The job ran longer than `TRANSCODER_JOB_TIMEOUT_SECONDS` |
| `destination_not_allowed` | A URL of the job points somewhere the worker may not connect to |
| `transcode_failed` | Anything else, with FFmpeg's message in `error_message` |

## FFmpeg

HDR tone mapping needs an FFmpeg built with the `zscale` (libzimg) and `tonemap` filters. Without them the worker says so when it starts, reports `"hdr_tonemap": false` in `/v1/health`, and falls back to converting the colors without tone mapping.

## Development

```bash
go vet ./...
go test ./...
```

The tests transcode short clips that FFmpeg generates, and skip what the local FFmpeg cannot do.

## License

MIT. See [LICENSE](LICENSE).
