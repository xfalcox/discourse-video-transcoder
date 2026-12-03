package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

var errAbortedByDiscourse = errors.New("aborted by discourse")

// jobError is a failure Discourse is told about under its own error code.
type jobError struct {
	code string
	err  error
}

func (e *jobError) Error() string { return e.err.Error() }
func (e *jobError) Unwrap() error { return e.err }

type JobRequest struct {
	JobID     string       `json:"job_id"`
	Input     JobInput     `json:"input"`
	Profile   JobProfile   `json:"profile"`
	Callbacks JobCallbacks `json:"callbacks"`
}

type JobInput struct {
	URL      string `json:"url"`
	SHA1     string `json:"sha1"`
	Filename string `json:"filename"`
	Filesize int64  `json:"filesize"`
}

type JobProfile struct {
	Packaging          string          `json:"packaging"`
	SegmentDurationSec int             `json:"segment_duration_sec"`
	MaxHeight          int             `json:"max_height"`
	LadderHeights      []int           `json:"ladder_heights"`
	RateControl        RateControlSpec `json:"rate_control"`
	HDRToSDR           bool            `json:"hdr_to_sdr"`
	Audio              AudioSpec       `json:"audio"`
	Poster             PosterSpec      `json:"poster"`
	Storyboard         StoryboardSpec  `json:"storyboard"`
	FallbackMP4        FallbackMP4Spec `json:"fallback_mp4"`
	Limits             LimitsSpec      `json:"limits"`
}

type RateControlSpec struct {
	Mode          string  `json:"mode"`
	CRF           int     `json:"crf"`
	MaxrateFactor float64 `json:"maxrate_factor"`
}

type AudioSpec struct {
	Codec       string `json:"codec"`
	BitrateKbps int    `json:"bitrate_kbps"`
	Channels    int    `json:"channels"`
}

type PosterSpec struct {
	Format          string `json:"format"`
	Width           int    `json:"width"`
	SkipBlackFrames bool   `json:"skip_black_frames"`
}

type StoryboardSpec struct {
	Enabled     bool `json:"enabled"`
	IntervalSec int  `json:"interval_sec"`
	ThumbWidth  int  `json:"thumb_width"`
	Columns     int  `json:"columns"`
}

type FallbackMP4Spec struct {
	Enabled   bool `json:"enabled"`
	MaxHeight int  `json:"max_height"`
}

type LimitsSpec struct {
	MaxDurationSec int `json:"max_duration_sec"`
}

type JobCallbacks struct {
	Token             string `json:"token"`
	PresignOutputsURL string `json:"presign_outputs_url"`
	ProgressURL       string `json:"progress_url"`
	CompleteURL       string `json:"complete_url"`
}

type Rendition struct {
	Height   int    `json:"height"`
	Width    int    `json:"width"`
	Bitrate  int    `json:"bitrate"`
	Codec    string `json:"codec"`
	Playlist string `json:"playlist"`
}

type PresignFile struct {
	Path        string `json:"path"`
	ContentType string `json:"content_type"`
	Size        int64  `json:"size"`
}

type PresignResponse struct {
	Uploads []struct {
		Path    string            `json:"path"`
		Method  string            `json:"method"`
		URL     string            `json:"url"`
		Headers map[string]string `json:"headers"`
	} `json:"uploads"`
}

func executeTranscodeJob(ctx context.Context, srv *Server, req JobRequest) error {
	jobDir, err := os.MkdirTemp(srv.cfg.WorkDir, "discourse-video-*")
	if err != nil {
		return fmt.Errorf("create scratch dir: %w", err)
	}
	defer os.RemoveAll(jobDir)

	outDir := filepath.Join(jobDir, "out")
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return err
	}

	// 1. Download source media
	srv.updateJobState(req.JobID, "probing", 2, "", "")
	inputPath := filepath.Join(jobDir, "input"+safeExt(req.Input.Filename))
	if err := srv.downloadInput(ctx, req.Input, inputPath); err != nil {
		return fmt.Errorf("download input: %w", err)
	}

	// 2. Probe source media with strict file-only protocol whitelist
	probe, err := probeVideo(ctx, inputPath)
	if err != nil {
		return fmt.Errorf("ffprobe failed: %w", err)
	}

	// Limits and billing both go by the duration, so a source that hides it is refused.
	if probe.DurationMs <= 0 {
		return &jobError{code: "duration_unknown", err: errors.New("could not tell how long the video is")}
	}

	if req.Profile.Limits.MaxDurationSec > 0 && probe.DurationMs > req.Profile.Limits.MaxDurationSec*1000 {
		_ = srv.postCallbackJSON(ctx, req.Callbacks.ProgressURL, req.Callbacks.Token, map[string]any{
			"state":            "probing",
			"progress_percent": 5,
			"probe":            probe,
		})
		return errAbortedByDiscourse
	}

	aborted, err := srv.reportProgress(ctx, req.Callbacks.ProgressURL, req.Callbacks.Token, "processing", 10, probe)
	if err != nil {
		return err
	}
	if aborted {
		return errAbortedByDiscourse
	}
	srv.updateJobState(req.JobID, "processing", 10, "", "")

	// 3. Compute capped ABR ladder (never upscales)
	heights := computeCappedLadder(probe.Height, req.Profile.MaxHeight, req.Profile.LadderHeights)
	segDur := req.Profile.SegmentDurationSec
	if segDur <= 0 {
		segDur = 4
	}
	crf := req.Profile.RateControl.CRF
	if crf <= 0 {
		crf = 23
	}

	// 4. Encode each CMAF fMP4 HLS rendition
	var renditions []Rendition
	for i, targetH := range heights {
		targetW := computeEvenWidth(probe.Width, probe.Height, targetH)
		variantRelDir := fmt.Sprintf("%dp", targetH)
		variantAbsDir := filepath.Join(outDir, variantRelDir)
		if err := os.MkdirAll(variantAbsDir, 0o755); err != nil {
			return err
		}

		bitrate := targetBitrateForHeight(targetH)
		if err := srv.encodeHLSRendition(ctx, inputPath, variantAbsDir, targetW, targetH, crf, bitrate, segDur, probe, req.Profile); err != nil {
			return fmt.Errorf("encode %dp: %w", targetH, err)
		}

		renditions = append(renditions, Rendition{
			Height:   targetH,
			Width:    targetW,
			Bitrate:  bitrate,
			Codec:    "h264",
			Playlist: variantRelDir + "/index.m3u8",
		})

		pct := 15 + int(float64(i+1)/float64(len(heights))*55)
		srv.updateJobState(req.JobID, "processing", pct, "", "")
		_, _ = srv.reportProgress(ctx, req.Callbacks.ProgressURL, req.Callbacks.Token, "processing", pct, nil)
	}

	// 5. Write master.m3u8
	masterContent := buildMasterPlaylist(renditions, probe.HasAudio)
	if err := os.WriteFile(filepath.Join(outDir, "master.m3u8"), []byte(masterContent), 0o644); err != nil {
		return err
	}

	// 6. Generate smart poster (skip black intro frames)
	posterRel := "poster.jpg"
	posterW := req.Profile.Poster.Width
	if posterW <= 0 {
		posterW = 1280
	}
	posterW = evenAtLeast2(minInt(posterW, probe.Width))
	if err := srv.generatePoster(ctx, inputPath, filepath.Join(outDir, posterRel), posterW, probe, req.Profile); err != nil {
		posterRel = ""
	}

	// 7. Generate WebVTT Storyboard sprite sheet
	var storyboardRel string
	if req.Profile.Storyboard.Enabled {
		if err := srv.generateStoryboard(ctx, inputPath, outDir, probe, req.Profile); err == nil {
			storyboardRel = "storyboard.vtt"
		}
	}

	// 8. Optional progressive fallback MP4
	var fallbackRel string
	if req.Profile.FallbackMP4.Enabled {
		maxH := req.Profile.FallbackMP4.MaxHeight
		if maxH <= 0 {
			maxH = 720
		}
		targetH := minInt(probe.Height, maxH)
		if targetH <= 0 {
			targetH = 720
		}
		targetW := computeEvenWidth(probe.Width, probe.Height, targetH)
		fallbackRel = "fallback_720p.mp4"
		if err := srv.encodeFallbackMP4(ctx, inputPath, filepath.Join(outDir, fallbackRel), targetW, targetH, crf, probe, req.Profile); err != nil {
			fallbackRel = ""
		}
	}

	srv.updateJobState(req.JobID, "processing", 85, "", "")
	_, _ = srv.reportProgress(ctx, req.Callbacks.ProgressURL, req.Callbacks.Token, "processing", 85, nil)

	// 9. Collect all output files and upload via zero-credential presign callback
	files, totalBytes, err := collectOutputFiles(outDir)
	if err != nil {
		return err
	}

	if err := srv.uploadOutputsViaPresign(ctx, req.Callbacks.PresignOutputsURL, req.Callbacks.Token, outDir, files); err != nil {
		return fmt.Errorf("upload outputs: %w", err)
	}

	// 10. Notify Discourse completion
	completePayload := map[string]any{
		"state":               "ready",
		"manifest_path":       "master.m3u8",
		"fallback_mp4_path":   fallbackRel,
		"storyboard_vtt_path": storyboardRel,
		"poster_path":         posterRel,
		"width":               probe.Width,
		"height":              probe.Height,
		"duration_ms":         probe.DurationMs,
		"frame_rate":          probe.FrameRate,
		"has_audio":           probe.HasAudio,
		"source_codec":        probe.SourceCodec,
		"hdr_format":          probe.HDRFormat,
		"total_output_bytes":  totalBytes,
		"renditions":          renditions,
	}

	if err := srv.postCallbackJSON(ctx, req.Callbacks.CompleteURL, req.Callbacks.Token, completePayload); err != nil {
		return fmt.Errorf("complete callback: %w", err)
	}

	srv.updateJobState(req.JobID, "ready", 100, "", "")
	return nil
}

func computeCappedLadder(sourceHeight, maxHeight int, requested []int) []int {
	if maxHeight <= 0 {
		maxHeight = 1080
	}
	if len(requested) == 0 {
		requested = []int{360, 540, 720, 1080}
	}
	capH := minInt(sourceHeight, maxHeight)
	if capH <= 0 {
		capH = maxHeight
	}

	var result []int
	seen := map[int]bool{}
	for _, h := range requested {
		if h > 0 && h <= capH && !seen[h] {
			seen[h] = true
			result = append(result, h)
		}
	}
	if len(result) == 0 {
		evenH := capH - (capH % 2)
		if evenH < 2 {
			evenH = 2
		}
		result = []int{evenH}
	}
	sort.Ints(result)
	return result
}

func computeEvenWidth(srcW, srcH, targetH int) int {
	if srcW <= 0 || srcH <= 0 {
		w := int(math.Round(float64(targetH) * 16.0 / 9.0))
		return w - (w % 2)
	}
	w := int(math.Round(float64(srcW) * float64(targetH) / float64(srcH)))
	if w%2 != 0 {
		w++
	}
	if w < 2 {
		w = 2
	}
	return w
}

func targetBitrateForHeight(h int) int {
	switch {
	case h <= 360:
		return 850_000
	case h <= 540:
		return 1_600_000
	case h <= 720:
		return 3_000_000
	case h <= 1080:
		return 5_200_000
	default:
		return 9_000_000
	}
}

// A picture that is rotated or whose pixels aren't square reaches the filters already
// turned, so it is scaled to the size it is displayed at and given square pixels.
func (s *Server) videoFilter(targetW, targetH int, probe *ProbeResult, profile JobProfile) string {
	filters := []string{fmt.Sprintf("scale=%d:%d:flags=lanczos", targetW, targetH)}
	filters = append(filters, s.sdrFilters(probe, profile)...)
	filters = append(filters, "setsar=1", "format=yuv420p")
	return strings.Join(filters, ",")
}

// sdrFilters brings an HDR picture down to what an SDR screen shows. It comes after
// scaling, as tone mapping works on floating point pixels and costs by the pixel.
func (s *Server) sdrFilters(probe *ProbeResult, profile JobProfile) []string {
	if !profile.HDRToSDR || probe.HDRFormat == "sdr" {
		return nil
	}
	if !s.toneMapping {
		// Without tone mapping the colors are only converted, and highlights clip.
		return []string{"colorspace=all=bt709:iall=bt2020:fast=1"}
	}

	transfer := "smpte2084"
	if probe.HDRFormat == "hlg" {
		transfer = "arib-std-b67"
	}
	return []string{
		// Phones often leave out some of these tags, and the conversion needs all of them.
		fmt.Sprintf("zscale=tin=%s:min=bt2020nc:pin=bt2020:rin=tv:t=linear:npl=100", transfer),
		"format=gbrpf32le",
		"zscale=p=bt709",
		"tonemap=tonemap=hable:desat=0",
		"zscale=t=bt709:m=bt709:r=tv",
	}
}

func sdrColorTags(probe *ProbeResult, profile JobProfile) []string {
	if !profile.HDRToSDR || probe.HDRFormat == "sdr" {
		return nil
	}
	return []string{"-color_primaries", "bt709", "-color_trc", "bt709", "-colorspace", "bt709"}
}

func (s *Server) encodeHLSRendition(
	ctx context.Context,
	inputPath, variantDir string,
	targetW, targetH, crf, maxBitrate, segDur int,
	probe *ProbeResult,
	profile JobProfile,
) error {
	args := []string{
		"-i", inputPath,
		"-vf", s.videoFilter(targetW, targetH, probe, profile),
		"-c:v", "libx264",
		"-preset", "veryfast",
		"-crf", strconv.Itoa(crf),
		"-maxrate", strconv.Itoa(maxBitrate),
		"-bufsize", strconv.Itoa(maxBitrate * 2),
		"-g", "48",
		"-keyint_min", "48",
		"-sc_threshold", "0",
	}
	args = append(args, sdrColorTags(probe, profile)...)

	if probe.HasAudio {
		audioKbps := profile.Audio.BitrateKbps
		if audioKbps <= 0 {
			audioKbps = 128
		}
		args = append(args, "-c:a", "aac", "-b:a", fmt.Sprintf("%dk", audioKbps), "-ac", "2", "-ar", "48000")
	} else {
		args = append(args, "-an")
	}

	args = append(args,
		"-f", "hls",
		"-hls_time", strconv.Itoa(segDur),
		"-hls_playlist_type", "vod",
		"-hls_segment_type", "fmp4",
		"-hls_fmp4_init_filename", "init.mp4",
		"-hls_segment_filename", filepath.Join(variantDir, "seg_%04d.m4s"),
		filepath.Join(variantDir, "index.m3u8"),
	)

	return runFFmpeg(ctx, args...)
}

func (s *Server) encodeFallbackMP4(
	ctx context.Context,
	inputPath, outputPath string,
	targetW, targetH, crf int,
	probe *ProbeResult,
	profile JobProfile,
) error {
	args := []string{
		"-i", inputPath,
		"-vf", s.videoFilter(targetW, targetH, probe, profile),
		"-c:v", "libx264",
		"-preset", "veryfast",
		"-crf", strconv.Itoa(crf),
		"-movflags", "+faststart",
	}
	args = append(args, sdrColorTags(probe, profile)...)
	if probe.HasAudio {
		args = append(args, "-c:a", "aac", "-b:a", "128k", "-ac", "2")
	} else {
		args = append(args, "-an")
	}
	args = append(args, outputPath)

	return runFFmpeg(ctx, args...)
}

func (s *Server) generatePoster(ctx context.Context, inputPath, outputPath string, width int, probe *ProbeResult, profile JobProfile) error {
	var filters []string
	if profile.Poster.SkipBlackFrames {
		filters = append(filters, "thumbnail=30")
	}
	filters = append(filters, fmt.Sprintf("scale=%d:-2", width))
	filters = append(filters, s.sdrFilters(probe, profile)...)
	filters = append(filters, "setsar=1", "format=yuvj420p")

	return runFFmpeg(
		ctx,
		"-i", inputPath,
		"-vf", strings.Join(filters, ","),
		"-frames:v", "1",
		"-q:v", "4",
		outputPath,
	)
}

func (s *Server) generateStoryboard(ctx context.Context, inputPath, outDir string, probe *ProbeResult, profile JobProfile) error {
	spec := profile.Storyboard
	interval := spec.IntervalSec
	if interval <= 0 {
		interval = 5
	}
	thumbW := spec.ThumbWidth
	if thumbW <= 0 {
		thumbW = 160
	}
	thumbH := evenAtLeast2(int(math.Round(float64(thumbW) * float64(probe.Height) / float64(probe.Width))))
	cols := spec.Columns
	if cols <= 0 {
		cols = 5
	}

	totalSec := math.Max(1, float64(probe.DurationMs)/1000.0)
	frameCount := int(math.Ceil(totalSec / float64(interval)))
	if frameCount < 1 {
		frameCount = 1
	}
	if frameCount > 100 {
		interval = int(math.Ceil(totalSec / 100.0))
		frameCount = int(math.Ceil(totalSec / float64(interval)))
	}
	rows := int(math.Ceil(float64(frameCount) / float64(cols)))

	filters := []string{fmt.Sprintf("fps=1/%d", interval), fmt.Sprintf("scale=%d:%d", thumbW, thumbH)}
	filters = append(filters, s.sdrFilters(probe, profile)...)
	filters = append(filters, "setsar=1", "format=yuvj420p", fmt.Sprintf("tile=%dx%d", cols, rows))

	err := runFFmpeg(
		ctx,
		"-i", inputPath,
		"-vf", strings.Join(filters, ","),
		"-frames:v", "1",
		"-q:v", "5",
		filepath.Join(outDir, "sprite_0.jpg"),
	)
	if err != nil {
		return err
	}

	vtt := buildStoryboardVTT(frameCount, interval, cols, thumbW, thumbH, "sprite_0.jpg")
	return os.WriteFile(filepath.Join(outDir, "storyboard.vtt"), []byte(vtt), 0o644)
}

// runFFmpeg reads local files only: the source is downloaded first, so FFmpeg never
// needs the network, and a crafted source can't make it open a connection.
func runFFmpeg(ctx context.Context, args ...string) error {
	base := []string{"-y", "-hide_banner", "-loglevel", "error", "-protocol_whitelist", "file,pipe"}
	cmd := exec.CommandContext(ctx, "ffmpeg", append(base, args...)...)
	// Gives up on a process that doesn't die when killed, so a job always ends.
	cmd.WaitDelay = 10 * time.Second
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("%w: %s", err, lastBytes(strings.TrimSpace(stderr.String()), 2000))
	}
	return nil
}

func lastBytes(text string, max int) string {
	if len(text) <= max {
		return text
	}
	return text[len(text)-max:]
}

func buildStoryboardVTT(frameCount, intervalSec, cols, thumbW, thumbH int, spriteName string) string {
	var b strings.Builder
	b.WriteString("WEBVTT\n\n")
	for i := 0; i < frameCount; i++ {
		start := i * intervalSec
		end := (i + 1) * intervalSec
		col := i % cols
		row := i / cols
		x := col * thumbW
		y := row * thumbH
		fmt.Fprintf(&b, "%s --> %s\n%s#xywh=%d,%d,%d,%d\n\n",
			formatVTTTime(start), formatVTTTime(end), spriteName, x, y, thumbW, thumbH)
	}
	return b.String()
}

func formatVTTTime(seconds int) string {
	h := seconds / 3600
	m := (seconds % 3600) / 60
	s := seconds % 60
	return fmt.Sprintf("%02d:%02d:%02d.000", h, m, s)
}

func buildMasterPlaylist(renditions []Rendition, hasAudio bool) string {
	var b strings.Builder
	b.WriteString("#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-INDEPENDENT-SEGMENTS\n")
	codecs := "avc1.64001f"
	if hasAudio {
		codecs += ",mp4a.40.2"
	}
	for _, r := range renditions {
		fmt.Fprintf(&b, "#EXT-X-STREAM-INF:BANDWIDTH=%d,RESOLUTION=%dx%d,CODECS=\"%s\"\n%s\n",
			r.Bitrate, r.Width, r.Height, codecs, r.Playlist)
	}
	return b.String()
}

func collectOutputFiles(outDir string) ([]PresignFile, int64, error) {
	var files []PresignFile
	var totalBytes int64
	err := filepath.Walk(outDir, func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() {
			return err
		}
		rel, err := filepath.Rel(outDir, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		files = append(files, PresignFile{
			Path:        rel,
			ContentType: contentTypeForExt(filepath.Ext(rel)),
			Size:        info.Size(),
		})
		totalBytes += info.Size()
		return nil
	})
	return files, totalBytes, err
}

func (s *Server) uploadOutputsViaPresign(ctx context.Context, presignURL, token, outDir string, files []PresignFile) error {
	payload, _ := json.Marshal(map[string]any{"files": files})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, presignURL, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")

	resp, err := s.egress.do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("presign-outputs returned HTTP %d: %s", resp.StatusCode, string(body))
	}

	var presigned PresignResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, 16<<20)).Decode(&presigned); err != nil {
		return err
	}

	// Only files this job produced may be sent; the response must not be able to
	// name any other path on disk.
	produced := make(map[string]bool, len(files))
	for _, f := range files {
		produced[f.Path] = true
	}
	for _, target := range presigned.Uploads {
		if !produced[target.Path] {
			return fmt.Errorf("presign-outputs returned an unexpected path: %q", target.Path)
		}
	}

	var wg sync.WaitGroup
	sem := make(chan struct{}, 6)
	errCh := make(chan error, len(presigned.Uploads))

	for _, target := range presigned.Uploads {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()

			method := target.Method
			if method == "" {
				method = http.MethodPut
			}
			fullPath := filepath.Join(outDir, filepath.FromSlash(target.Path))
			if err := s.uploadFile(ctx, method, target.URL, target.Headers, fullPath); err != nil {
				errCh <- fmt.Errorf("upload %s: %w", target.Path, err)
			}
		}()
	}

	wg.Wait()
	close(errCh)
	for e := range errCh {
		if e != nil {
			return e
		}
	}
	return nil
}

func (s *Server) uploadFile(ctx context.Context, method, url string, headers map[string]string, path string) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(ctx, method, url, file)
	if err != nil {
		return err
	}
	// A presigned upload is refused without its length, which a file doesn't declare.
	req.ContentLength = info.Size()
	for k, v := range headers {
		req.Header.Set(k, v)
	}

	resp, err := s.egress.do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, string(body))
	}
	return nil
}

func (s *Server) reportProgress(ctx context.Context, url, token, state string, pct int, probe *ProbeResult) (bool, error) {
	if url == "" {
		return false, nil
	}
	payload := map[string]any{
		"state":            state,
		"progress_percent": pct,
	}
	if probe != nil {
		payload["probe"] = probe
	}
	body, _ := json.Marshal(payload)
	ctx, cancel := context.WithTimeout(ctx, callbackTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return false, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")

	resp, err := s.egress.do(req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()

	var parsed struct {
		Abort bool `json:"abort"`
	}
	_ = json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&parsed)
	return parsed.Abort || resp.StatusCode == http.StatusUnprocessableEntity, nil
}

func (s *Server) postCallbackJSON(ctx context.Context, url, token string, payload any) error {
	if url == "" {
		return nil
	}
	body, _ := json.Marshal(payload)
	ctx, cancel := context.WithTimeout(ctx, callbackTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")

	resp, err := s.egress.do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("callback %s returned HTTP %d: %s", url, resp.StatusCode, string(msg))
	}
	return nil
}

// downloadInput stops at the size Discourse declared for the source, or at the worker's
// own limit, so a source can't fill the disk.
func (s *Server) downloadInput(ctx context.Context, input JobInput, dest string) error {
	limit := s.cfg.MaxInputBytes
	if input.Filesize > limit {
		return &jobError{code: "input_too_large", err: fmt.Errorf("source is %d bytes, over the %d allowed", input.Filesize, limit)}
	}
	if input.Filesize > 0 {
		limit = input.Filesize
	}
	tooLarge := &jobError{code: "input_too_large", err: fmt.Errorf("source is larger than the %d bytes allowed", limit)}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, input.URL, nil)
	if err != nil {
		return err
	}
	resp, err := s.egress.do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("HTTP %d downloading source", resp.StatusCode)
	}
	if resp.ContentLength > limit {
		return tooLarge
	}

	f, err := os.Create(dest)
	if err != nil {
		return err
	}
	defer f.Close()
	written, err := io.Copy(f, io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return err
	}
	if written > limit {
		return tooLarge
	}
	return nil
}

func safeExt(filename string) string {
	ext := strings.ToLower(filepath.Ext(filename))
	switch ext {
	case ".mp4", ".mov", ".webm", ".mkv", ".avi", ".m4v", ".ogv":
		return ext
	default:
		return ".mp4"
	}
}

func contentTypeForExt(ext string) string {
	switch strings.ToLower(ext) {
	case ".m3u8":
		return "application/vnd.apple.mpegurl"
	case ".m4s":
		return "video/iso.segment"
	case ".mp4":
		return "video/mp4"
	case ".vtt":
		return "text/vtt; charset=utf-8"
	case ".jpg", ".jpeg":
		return "image/jpeg"
	default:
		return "application/octet-stream"
	}
}

func evenAtLeast2(n int) int {
	if n%2 != 0 {
		n++
	}
	if n < 2 {
		n = 2
	}
	return n
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
