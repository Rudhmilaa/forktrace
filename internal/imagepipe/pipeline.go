// Package imagepipe publishes image_v1 artifacts.
//
// Stable key, relative to the scratch directory:
//
//	jobs/{jobID}/artifacts/normalize.png
//	jobs/{jobID}/artifacts/thumbnail.png
//	jobs/{jobID}/artifacts/manifest.json
//
// Publish writes a complete temp file, fsyncs it, links it to the stable key
// (no overwrite), fsyncs the directory, and removes the temp name.
// Validate must succeed before a worker adopts an existing file.
package imagepipe

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	_ "image/jpeg"
	"image/png"
	"io"
	"math"
	"os"
	"path/filepath"

	"forktrace/internal/workflow"
)

var ErrExists = errors.New("artifact exists")

func StablePath(scratch, jobID, step string) (abs string, rel string, err error) {
	file, ok := workflow.ArtifactFile(step)
	if !ok {
		return "", "", fmt.Errorf("unknown step %s", step)
	}
	rel = "jobs/" + jobID + "/artifacts/" + file
	abs = filepath.Join(scratch, "jobs", jobID, "artifacts", file)
	return abs, rel, nil
}

func PartialPath(scratch, jobID, step, attemptID string) (string, error) {
	if _, ok := workflow.ArtifactFile(step); !ok {
		return "", fmt.Errorf("unknown step %s", step)
	}
	return filepath.Join(scratch, "jobs", jobID, "tmp", step+"-"+attemptID+".partial"), nil
}

func Normalize(srcPath, partialPath string) error {
	return scaleFile(srcPath, partialPath, 512)
}

func Thumbnail(srcPath, partialPath string) error {
	return scaleFile(srcPath, partialPath, 128)
}

func WriteManifest(jobID, inputPath, normalizePath, thumbnailPath, partialPath string) error {
	inputHash, err := HashFile(inputPath)
	if err != nil {
		return err
	}
	normalizeHash, err := HashFile(normalizePath)
	if err != nil {
		return err
	}
	thumbnailHash, err := HashFile(thumbnailPath)
	if err != nil {
		return err
	}
	body, err := json.Marshal(manifestDoc{
		Workflow:        workflow.NameImageV1,
		JobID:           jobID,
		InputSHA256:     inputHash,
		NormalizeSHA256: normalizeHash,
		ThumbnailSHA256: thumbnailHash,
	})
	if err != nil {
		return err
	}
	return writeComplete(partialPath, body)
}

func Validate(step, path string) (string, error) {
	body, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	if len(body) == 0 {
		return "", fmt.Errorf("empty artifact")
	}
	sum := sha256.Sum256(body)
	hash := hex.EncodeToString(sum[:])
	switch workflow.StepName(step) {
	case workflow.StepNormalize, workflow.StepThumbnail:
		if len(body) < 8 || string(body[:8]) != "\x89PNG\r\n\x1a\n" {
			return "", fmt.Errorf("not a png")
		}
		if _, err := png.Decode(bytes.NewReader(body)); err != nil {
			return "", fmt.Errorf("decode png: %w", err)
		}
	case workflow.StepManifest:
		var doc manifestDoc
		if err := json.Unmarshal(body, &doc); err != nil {
			return "", fmt.Errorf("decode manifest: %w", err)
		}
		if doc.Workflow != workflow.NameImageV1 || doc.JobID == "" || !hex64(doc.InputSHA256) || !hex64(doc.NormalizeSHA256) || !hex64(doc.ThumbnailSHA256) {
			return "", fmt.Errorf("manifest fields are incomplete")
		}
	default:
		return "", fmt.Errorf("unknown step %s", step)
	}
	return hash, nil
}

func Publish(partialPath, stablePath string) error {
	f, err := os.Open(partialPath)
	if err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(stablePath), 0o755); err != nil {
		return err
	}
	if _, err := os.Stat(stablePath); err == nil {
		return ErrExists
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := os.Link(partialPath, stablePath); err != nil {
		if errors.Is(err, os.ErrExist) {
			return ErrExists
		}
		return err
	}
	if err := syncDir(filepath.Dir(stablePath)); err != nil {
		return err
	}
	return os.Remove(partialPath)
}

func HashFile(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func Quarantine(path string, token int64) (string, error) {
	dest := fmt.Sprintf("%s.quarantine-%d", path, token)
	if err := os.Rename(path, dest); err != nil {
		return "", err
	}
	return dest, nil
}

type manifestDoc struct {
	Workflow        string `json:"workflow"`
	JobID           string `json:"job_id"`
	InputSHA256     string `json:"input_sha256"`
	NormalizeSHA256 string `json:"normalize_sha256"`
	ThumbnailSHA256 string `json:"thumbnail_sha256"`
}

func scaleFile(srcPath, partialPath string, maxEdge int) error {
	f, err := os.Open(srcPath)
	if err != nil {
		return err
	}
	img, _, err := image.Decode(f)
	f.Close()
	if err != nil {
		return fmt.Errorf("decode %s: %w", srcPath, err)
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, scaleTo(img, maxEdge)); err != nil {
		return err
	}
	return writeComplete(partialPath, buf.Bytes())
}

func scaleTo(src image.Image, maxEdge int) *image.NRGBA {
	b := src.Bounds()
	w, h := b.Dx(), b.Dy()
	if w < 1 || h < 1 {
		return image.NewNRGBA(image.Rect(0, 0, 1, 1))
	}
	nw, nh := w, h
	if edge := max(w, h); edge > maxEdge {
		nw = max(1, int(math.Round(float64(w)*float64(maxEdge)/float64(edge))))
		nh = max(1, int(math.Round(float64(h)*float64(maxEdge)/float64(edge))))
	}
	dst := image.NewNRGBA(image.Rect(0, 0, nw, nh))
	for y := 0; y < nh; y++ {
		sy := b.Min.Y + (y*h)/nh
		if sy >= b.Max.Y {
			sy = b.Max.Y - 1
		}
		for x := 0; x < nw; x++ {
			sx := b.Min.X + (x*w)/nw
			if sx >= b.Max.X {
				sx = b.Max.X - 1
			}
			dst.Set(x, y, src.At(sx, sy))
		}
	}
	return dst
}

func writeComplete(path string, body []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	if _, err := f.Write(body); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func hex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for _, c := range s {
		switch {
		case c >= '0' && c <= '9', c >= 'a' && c <= 'f':
		default:
			return false
		}
	}
	return true
}
