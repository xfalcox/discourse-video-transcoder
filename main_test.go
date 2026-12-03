package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestComputeCappedLadderNeverUpscales(t *testing.T) {
	got := computeCappedLadder(720, 1080, []int{360, 540, 720, 1080})
	want := []int{360, 540, 720}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got %v, want %v", got, want)
		}
	}

	small := computeCappedLadder(240, 1080, []int{360, 720})
	if len(small) != 1 || small[0] != 240 {
		t.Fatalf("expected source height fallback [240], got %v", small)
	}
}

func signedRequest(t *testing.T, secret, method, url, path string, body []byte) *http.Request {
	t.Helper()
	ts := strconv.FormatInt(time.Now().Unix(), 10)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(ts + "." + method + "\n" + path + "\n"))
	mac.Write(body)

	req, err := http.NewRequest(method, url+path, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Discourse-Video-Timestamp", ts)
	req.Header.Set("X-Discourse-Video-Signature", hex.EncodeToString(mac.Sum(nil)))
	return req
}

func TestRejectsUnsignedRequestsWithoutSecret(t *testing.T) {
	srv := NewServer(Config{WorkDir: t.TempDir(), MaxWorkers: 1})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	resp, err := http.DefaultClient.Do(signedRequest(t, "", http.MethodGet, ts.URL, "/v1/health", nil))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 when no secret is configured, got %d", resp.StatusCode)
	}
}

func TestSignatureIsBoundToMethodAndPath(t *testing.T) {
	srv := NewServer(Config{SharedSecret: "super_secret", WorkDir: t.TempDir(), MaxWorkers: 1})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	health := signedRequest(t, "super_secret", http.MethodGet, ts.URL, "/v1/health", nil)
	replay, _ := http.NewRequest(http.MethodDelete, ts.URL+"/v1/jobs/some_job", nil)
	replay.Header = health.Header.Clone()

	resp, err := http.DefaultClient.Do(replay)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected a replayed signature to be rejected, got %d", resp.StatusCode)
	}
}

func TestVerifyHMACAndHealthEndpoint(t *testing.T) {
	srv := NewServer(Config{SharedSecret: "super_secret", WorkDir: t.TempDir(), MaxWorkers: 2})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	// Unsigned request rejected
	resp, err := http.Get(ts.URL + "/v1/health")
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", resp.StatusCode)
	}

	// Properly signed request accepted
	req := signedRequest(t, "super_secret", http.MethodGet, ts.URL, "/v1/health", nil)
	resp2, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp2.StatusCode)
	}
}

const testSecret = "e2e_secret"

func requireFFmpeg(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg not available")
	}
}

// generateVideo has FFmpeg write a short clip to a file in a temporary directory.
func generateVideo(t *testing.T, name string, args ...string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	base := []string{"-y", "-hide_banner", "-loglevel", "error"}
	cmd := exec.Command("ffmpeg", append(append(base, args...), path)...)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("generate %s: %v (%s)", name, err, string(out))
	}
	return path
}

func testSource(t *testing.T) string {
	t.Helper()
	return generateVideo(t, "sample.mp4",
		"-f", "lavfi", "-i", "testsrc=duration=2:size=640x360:rate=24",
		"-f", "lavfi", "-i", "sine=frequency=440:duration=2",
		"-c:v", "libx264", "-pix_fmt", "yuv420p", "-c:a", "aac",
	)
}

func testProfile() JobProfile {
	return JobProfile{
		Packaging:          "cmaf_hls",
		SegmentDurationSec: 2,
		MaxHeight:          1080,
		LadderHeights:      []int{360, 720, 1080},
		RateControl:        RateControlSpec{Mode: "crf", CRF: 26},
		HDRToSDR:           true,
		Audio:              AudioSpec{Codec: "aac", BitrateKbps: 96, Channels: 2},
		Poster:             PosterSpec{Format: "jpg", Width: 640, SkipBlackFrames: true},
		Storyboard:         StoryboardSpec{Enabled: true, IntervalSec: 1, ThumbWidth: 160, Columns: 2},
		FallbackMP4:        FallbackMP4Spec{Enabled: true, MaxHeight: 720},
		Limits:             LimitsSpec{MaxDurationSec: 60},
	}
}

// jobResult is what a stand-in for Discourse received from a job.
type jobResult struct {
	completed map[string]any
	uploaded  map[string][]byte
}

func (r jobResult) uploadedNames() []string {
	names := make([]string, 0, len(r.uploaded))
	for name := range r.uploaded {
		names = append(names, name)
	}
	return names
}

// runJob submits a job for a source to a worker and waits for what the worker reports
// when it is done. The source's declared size is its real one unless the job says otherwise.
func runJob(t *testing.T, cfg Config, sourcePath string, customize func(*JobRequest)) jobResult {
	t.Helper()

	var mu sync.Mutex
	result := jobResult{uploaded: map[string][]byte{}}
	done := make(chan struct{}, 1)

	var discourse *httptest.Server
	discourse = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/source":
			http.ServeFile(w, r, sourcePath)
		case r.URL.Path == "/presign":
			var body struct {
				Files []PresignFile `json:"files"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			var uploads []map[string]any
			for _, f := range body.Files {
				uploads = append(uploads, map[string]any{
					"path":    f.Path,
					"method":  "PUT",
					"url":     discourse.URL + "/put/" + f.Path,
					"headers": map[string]string{"Content-Type": f.ContentType},
				})
			}
			writeJSON(w, http.StatusOK, map[string]any{"uploads": uploads})
		case strings.HasPrefix(r.URL.Path, "/put/"):
			data, _ := io.ReadAll(r.Body)
			mu.Lock()
			result.uploaded[strings.TrimPrefix(r.URL.Path, "/put/")] = data
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		case r.URL.Path == "/progress":
			writeJSON(w, http.StatusOK, map[string]any{"ok": true, "abort": false})
		case r.URL.Path == "/complete":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			result.completed = body
			mu.Unlock()
			writeJSON(w, http.StatusOK, map[string]any{"ok": true})
			select {
			case done <- struct{}{}:
			default:
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(discourse.Close)

	cfg.SharedSecret = testSecret
	cfg.WorkDir = t.TempDir()
	cfg.MaxWorkers = 1
	// The stand-in for Discourse listens on loopback.
	cfg.AllowPrivateNetworks = true
	worker := httptest.NewServer(NewServer(cfg).Routes())
	t.Cleanup(worker.Close)

	info, err := os.Stat(sourcePath)
	if err != nil {
		t.Fatal(err)
	}
	job := JobRequest{
		JobID:   "job_" + strings.ReplaceAll(t.Name(), "/", "_"),
		Input:   JobInput{URL: discourse.URL + "/source", Filename: filepath.Base(sourcePath), Filesize: info.Size()},
		Profile: testProfile(),
		Callbacks: JobCallbacks{
			Token:             "cb_tok_1",
			PresignOutputsURL: discourse.URL + "/presign",
			ProgressURL:       discourse.URL + "/progress",
			CompleteURL:       discourse.URL + "/complete",
		},
	}
	if customize != nil {
		customize(&job)
	}
	payload, _ := json.Marshal(job)

	resp, err := http.DefaultClient.Do(signedRequest(t, testSecret, http.MethodPost, worker.URL, "/v1/jobs", payload))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202, got %d", resp.StatusCode)
	}

	select {
	case <-done:
	case <-time.After(60 * time.Second):
		t.Fatal("timed out waiting for the job to report back")
	}

	mu.Lock()
	defer mu.Unlock()
	return result
}

// probeUploaded has ffprobe describe the first video stream of a file a job uploaded.
func probeUploaded(t *testing.T, data []byte, entries string) map[string]any {
	t.Helper()
	path := filepath.Join(t.TempDir(), "uploaded.mp4")
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	out, err := exec.Command(
		"ffprobe", "-v", "error", "-select_streams", "v:0",
		"-show_entries", "stream="+entries, "-print_format", "json", path,
	).Output()
	if err != nil {
		t.Fatalf("ffprobe: %v", err)
	}
	var parsed struct {
		Streams []map[string]any `json:"streams"`
	}
	if err := json.Unmarshal(out, &parsed); err != nil || len(parsed.Streams) == 0 {
		t.Fatalf("ffprobe gave no stream: %s", string(out))
	}
	return parsed.Streams[0]
}

func TestEndToEndFFmpegCMAFHLSTranscode(t *testing.T) {
	requireFFmpeg(t)

	result := runJob(t, Config{}, testSource(t), nil)

	if result.completed["state"] != "ready" {
		t.Fatalf("expected ready state, got %+v", result.completed)
	}
	requiredFiles := []string{"master.m3u8", "360p/index.m3u8", "360p/init.mp4", "poster.jpg", "storyboard.vtt", "sprite_0.jpg", "fallback_720p.mp4"}
	for _, f := range requiredFiles {
		if len(result.uploaded[f]) == 0 {
			t.Errorf("expected non-empty output file %q, uploaded: %v", f, result.uploadedNames())
		}
	}
	if !strings.Contains(string(result.uploaded["master.m3u8"]), "360p/index.m3u8") {
		t.Errorf("master.m3u8 missing 360p variant: %s", string(result.uploaded["master.m3u8"]))
	}
	if !strings.Contains(string(result.uploaded["storyboard.vtt"]), "sprite_0.jpg#xywh=") {
		t.Errorf("storyboard.vtt missing xywh cues: %s", string(result.uploaded["storyboard.vtt"]))
	}
	if _, exists := result.uploaded["720p/index.m3u8"]; exists {
		t.Errorf("should not upscale 360p input to 720p")
	}
}

func TestRotatedSourceKeepsItsShape(t *testing.T) {
	requireFFmpeg(t)

	// What a phone held upright records: a landscape picture and a note to turn it.
	upright := generateVideo(t, "upright.mp4", "-display_rotation", "90", "-i", testSource(t), "-c", "copy")

	result := runJob(t, Config{}, upright, nil)

	if result.completed["state"] != "ready" {
		t.Fatalf("expected ready state, got %+v", result.completed)
	}
	if result.completed["width"] != float64(360) || result.completed["height"] != float64(640) {
		t.Errorf("expected the size the video is displayed at, 360x640, got %vx%v",
			result.completed["width"], result.completed["height"])
	}
	if !strings.Contains(string(result.uploaded["master.m3u8"]), "RESOLUTION=204x360") {
		t.Errorf("expected an upright 360p rendition: %s", string(result.uploaded["master.m3u8"]))
	}

	fallback := probeUploaded(t, result.uploaded["fallback_720p.mp4"], "width,height")
	if fallback["width"] != float64(360) || fallback["height"] != float64(640) {
		t.Errorf("expected an upright 360x640 fallback, got %vx%v", fallback["width"], fallback["height"])
	}
}

func TestSourceWithoutADurationInItsHeaderIsMeasured(t *testing.T) {
	requireFFmpeg(t)

	// Written to a stream, as a browser's recorder does, so the header has no duration.
	streamed := filepath.Join(t.TempDir(), "streamed.mkv")
	out, err := exec.Command(
		"ffmpeg", "-hide_banner", "-loglevel", "error",
		"-f", "lavfi", "-i", "testsrc=duration=2:size=320x180:rate=24",
		"-c:v", "libx264", "-pix_fmt", "yuv420p", "-f", "matroska", "pipe:1",
	).Output()
	if err != nil {
		t.Fatalf("generate streamed source: %v", err)
	}
	if err := os.WriteFile(streamed, out, 0o644); err != nil {
		t.Fatal(err)
	}

	probe, err := probeVideo(context.Background(), streamed)
	if err != nil {
		t.Fatal(err)
	}
	if probe.DurationMs < 1800 || probe.DurationMs > 2100 {
		t.Errorf("expected about 2000ms, got %d", probe.DurationMs)
	}
}

func TestSourceLargerThanDeclaredIsRefused(t *testing.T) {
	requireFFmpeg(t)

	result := runJob(t, Config{}, testSource(t), func(job *JobRequest) { job.Input.Filesize = 1024 })

	if result.completed["state"] != "failed" || result.completed["error_code"] != "input_too_large" {
		t.Fatalf("expected the job to fail as input_too_large, got %+v", result.completed)
	}
	if len(result.uploaded) != 0 {
		t.Errorf("expected nothing to be uploaded, got %v", result.uploadedNames())
	}
}

func TestSourceOverTheWorkersLimitIsRefused(t *testing.T) {
	requireFFmpeg(t)

	result := runJob(t, Config{MaxInputBytes: 1024}, testSource(t), nil)

	if result.completed["state"] != "failed" || result.completed["error_code"] != "input_too_large" {
		t.Fatalf("expected the job to fail as input_too_large, got %+v", result.completed)
	}
}

func TestJobThatRunsTooLongIsStopped(t *testing.T) {
	requireFFmpeg(t)

	result := runJob(t, Config{JobTimeout: time.Millisecond}, testSource(t), nil)

	if result.completed["state"] != "failed" || result.completed["error_code"] != "timed_out" {
		t.Fatalf("expected the job to fail as timed_out, got %+v", result.completed)
	}
}

func TestHDRSourceIsToneMappedToSDR(t *testing.T) {
	requireFFmpeg(t)
	if !detectToneMapping() {
		t.Skip("this ffmpeg has no zscale or tonemap filter")
	}
	encoders, _ := exec.Command("ffmpeg", "-hide_banner", "-encoders").Output()
	if !strings.Contains(string(encoders), "libx265") {
		t.Skip("this ffmpeg cannot encode an HDR test source")
	}

	hdr := generateVideo(t, "hdr.mp4",
		"-f", "lavfi", "-i", "testsrc2=duration=1:size=640x360:rate=24",
		"-c:v", "libx265", "-pix_fmt", "yuv420p10le",
		"-x265-params", "log-level=error:colorprim=bt2020:transfer=smpte2084:colormatrix=bt2020nc",
	)

	result := runJob(t, Config{}, hdr, nil)

	if result.completed["state"] != "ready" || result.completed["hdr_format"] != "pq" {
		t.Fatalf("expected a ready video detected as pq, got %+v", result.completed)
	}
	fallback := probeUploaded(t, result.uploaded["fallback_720p.mp4"], "pix_fmt,color_transfer,color_primaries")
	if fallback["pix_fmt"] != "yuv420p" || fallback["color_transfer"] != "bt709" || fallback["color_primaries"] != "bt709" {
		t.Errorf("expected an 8-bit BT.709 fallback, got %+v", fallback)
	}
	for _, name := range []string{"poster.jpg", "sprite_0.jpg"} {
		if len(result.uploaded[name]) == 0 {
			t.Errorf("expected %s to be made from an HDR source, uploaded: %v", name, result.uploadedNames())
		}
	}
}

func TestEgressRefusesAddressesThatAreNotPublic(t *testing.T) {
	internal := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer internal.Close()

	req, _ := http.NewRequest(http.MethodGet, internal.URL, nil)
	if _, err := newEgress(false, nil).do(req); !errors.Is(err, errEgressDenied) {
		t.Fatalf("expected a loopback address to be refused, got %v", err)
	}

	resp, err := newEgress(true, nil).do(req)
	if err != nil {
		t.Fatalf("expected a loopback address to be reachable when private networks are allowed, got %v", err)
	}
	resp.Body.Close()

	for address, public := range map[string]bool{
		"8.8.8.8":              true,
		"2606:4700:4700::1111": true,
		"127.0.0.1":            false,
		"10.1.2.3":             false,
		"172.16.0.9":           false,
		"192.168.1.1":          false,
		"169.254.169.254":      false,
		"100.64.0.1":           false,
		"0.0.0.0":              false,
		"::1":                  false,
		"fd00::1":              false,
		"fe80::1":              false,
		"::ffff:10.0.0.1":      false,
		"64:ff9b::a00:1":       false,
	} {
		if got := isPublicAddr(netip.MustParseAddr(address)); got != public {
			t.Errorf("isPublicAddr(%s) = %v, want %v", address, got, public)
		}
	}
}

func TestEgressKeepsToAllowedHosts(t *testing.T) {
	e := newEgress(true, []string{"forum.example.com", " Files.Example.com "})

	for rawURL, allowed := range map[string]bool{
		"https://forum.example.com/videos/x": true,
		"https://files.example.com/x.mp4":    true,
		"https://elsewhere.example.com/x":    false,
		"ftp://forum.example.com/x":          false,
	} {
		u, _ := url.Parse(rawURL)
		if err := e.check(u); (err == nil) != allowed {
			t.Errorf("check(%s) = %v, allowed should be %v", rawURL, err, allowed)
		}
	}
}

func TestDisplaySizeFollowsRotationAndPixelShape(t *testing.T) {
	quarterTurn := -90.0
	turned := &probedStream{Width: 1920, Height: 1080}
	turned.SideDataList = append(turned.SideDataList, struct {
		Rotation *float64 `json:"rotation"`
	}{&quarterTurn})
	if w, h := displaySize(turned); w != 1080 || h != 1920 {
		t.Errorf("expected a turned 1920x1080 to display as 1080x1920, got %dx%d", w, h)
	}

	tagged := &probedStream{Width: 1920, Height: 1080}
	tagged.Tags.Rotate = "180"
	if w, h := displaySize(tagged); w != 1920 || h != 1080 {
		t.Errorf("expected a half turn to keep 1920x1080, got %dx%d", w, h)
	}

	anamorphic := &probedStream{Width: 1440, Height: 1080, SampleAspectRatio: "4:3"}
	if w, h := displaySize(anamorphic); w != 1920 || h != 1080 {
		t.Errorf("expected 1440x1080 with 4:3 pixels to display as 1920x1080, got %dx%d", w, h)
	}
}
