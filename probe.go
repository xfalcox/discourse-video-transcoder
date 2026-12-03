package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"os/exec"
	"strconv"
	"strings"
)

// ProbeResult describes a source the way a viewer sees it: Width and Height are those of
// the picture once its rotation and pixel shape are applied, which is also what FFmpeg
// hands to the filters.
type ProbeResult struct {
	DurationMs  int     `json:"duration_ms"`
	Width       int     `json:"width"`
	Height      int     `json:"height"`
	FrameRate   float64 `json:"frame_rate"`
	HasAudio    bool    `json:"has_audio"`
	SourceCodec string  `json:"source_codec"`
	HDRFormat   string  `json:"hdr_format"`
}

type probedStream struct {
	CodecType         string `json:"codec_type"`
	CodecName         string `json:"codec_name"`
	Width             int    `json:"width"`
	Height            int    `json:"height"`
	AvgFrameRate      string `json:"avg_frame_rate"`
	ColorTransfer     string `json:"color_transfer"`
	SampleAspectRatio string `json:"sample_aspect_ratio"`
	Duration          string `json:"duration"`
	Disposition       struct {
		AttachedPic int `json:"attached_pic"`
	} `json:"disposition"`
	Tags struct {
		Rotate string `json:"rotate"`
	} `json:"tags"`
	SideDataList []struct {
		Rotation *float64 `json:"rotation"`
	} `json:"side_data_list"`
}

func probeVideo(ctx context.Context, inputPath string) (*ProbeResult, error) {
	cmd := exec.CommandContext(
		ctx,
		"ffprobe",
		"-v", "error",
		"-protocol_whitelist", "file,pipe",
		"-print_format", "json",
		"-show_format",
		"-show_streams",
		inputPath,
	)
	out, err := cmd.Output()
	if err != nil {
		return nil, err
	}

	var parsed struct {
		Format struct {
			Duration string `json:"duration"`
		} `json:"format"`
		Streams []probedStream `json:"streams"`
	}
	if err := json.Unmarshal(out, &parsed); err != nil {
		return nil, err
	}

	res := &ProbeResult{HDRFormat: "sdr"}
	res.DurationMs = parseDurationMs(parsed.Format.Duration)

	var video *probedStream
	for i := range parsed.Streams {
		st := &parsed.Streams[i]
		switch st.CodecType {
		case "video":
			// Cover art is a video stream too.
			if video == nil && st.Disposition.AttachedPic == 0 {
				video = st
			}
		case "audio":
			res.HasAudio = true
		}
	}
	if video == nil || video.Width == 0 || video.Height == 0 {
		return nil, errors.New("no video stream detected")
	}

	res.Width, res.Height = displaySize(video)
	res.SourceCodec = video.CodecName
	res.FrameRate = parseFrameRate(video.AvgFrameRate)
	switch strings.ToLower(video.ColorTransfer) {
	case "smpte2084":
		res.HDRFormat = "pq"
	case "arib-std-b67":
		res.HDRFormat = "hlg"
	}

	// A file that was written to a stream, as a browser's recorder does, has no duration
	// in its header.
	if res.DurationMs == 0 {
		res.DurationMs = parseDurationMs(video.Duration)
	}
	if res.DurationMs == 0 {
		res.DurationMs = measureDurationMs(ctx, inputPath)
	}

	return res, nil
}

func displaySize(st *probedStream) (int, int) {
	width, height := st.Width, st.Height

	if num, den, ok := parseRatio(st.SampleAspectRatio); ok && num != den {
		width = int(math.Round(float64(width) * num / den))
	}

	if quarterTurns(st)%2 != 0 {
		width, height = height, width
	}
	return width, height
}

func quarterTurns(st *probedStream) int {
	degrees := 0.0
	if tagged, err := strconv.ParseFloat(st.Tags.Rotate, 64); err == nil {
		degrees = tagged
	}
	for _, sideData := range st.SideDataList {
		if sideData.Rotation != nil {
			degrees = *sideData.Rotation
		}
	}
	turns := int(math.Round(degrees/90)) % 4
	if turns < 0 {
		turns += 4
	}
	return turns
}

// measureDurationMs reads the whole file without decoding it and returns where its video
// ends, or 0 when that cannot be told.
func measureDurationMs(ctx context.Context, inputPath string) int {
	cmd := exec.CommandContext(
		ctx,
		"ffmpeg",
		"-v", "error",
		"-nostats",
		"-progress", "pipe:1",
		"-protocol_whitelist", "file,pipe",
		"-i", inputPath,
		"-map", "0:v:0",
		"-c", "copy",
		"-f", "null",
		"-",
	)
	out, err := cmd.Output()
	if err != nil {
		return 0
	}

	var lastMicros int64
	scanner := bufio.NewScanner(bytes.NewReader(out))
	for scanner.Scan() {
		value, found := strings.CutPrefix(scanner.Text(), "out_time_us=")
		if !found {
			continue
		}
		if micros, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64); err == nil && micros > lastMicros {
			lastMicros = micros
		}
	}
	return int(lastMicros / 1000)
}

func parseDurationMs(raw string) int {
	seconds, err := strconv.ParseFloat(raw, 64)
	if err != nil || seconds <= 0 || math.IsInf(seconds, 0) || math.IsNaN(seconds) {
		return 0
	}
	return int(math.Round(seconds * 1000))
}

func parseRatio(raw string) (float64, float64, bool) {
	left, right, found := strings.Cut(raw, ":")
	if !found {
		return 0, 0, false
	}
	num, err1 := strconv.ParseFloat(left, 64)
	den, err2 := strconv.ParseFloat(right, 64)
	if err1 != nil || err2 != nil || num <= 0 || den <= 0 {
		return 0, 0, false
	}
	return num, den, true
}

func parseFrameRate(raw string) float64 {
	parts := strings.Split(raw, "/")
	if len(parts) == 2 {
		num, err1 := strconv.ParseFloat(parts[0], 64)
		den, err2 := strconv.ParseFloat(parts[1], 64)
		if err1 == nil && err2 == nil && den > 0 {
			return math.Round((num/den)*100) / 100
		}
	}
	v, _ := strconv.ParseFloat(raw, 64)
	return v
}
