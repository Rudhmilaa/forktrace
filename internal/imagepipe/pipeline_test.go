package imagepipe

import (
	"bytes"
	"image"
	"image/png"
	"os"
	"path/filepath"
	"testing"
)

func TestStableKey(t *testing.T) {
	dir := t.TempDir()
	abs, rel, err := StablePath(dir, "job_1", "normalize")
	if err != nil {
		t.Fatal(err)
	}
	if rel != "jobs/job_1/artifacts/normalize.png" {
		t.Fatalf("rel = %s", rel)
	}
	if abs != filepath.Join(dir, "jobs", "job_1", "artifacts", "normalize.png") {
		t.Fatalf("abs = %s", abs)
	}
	partial, err := PartialPath(dir, "job_1", "thumbnail", "att_1")
	if err != nil {
		t.Fatal(err)
	}
	if partial != filepath.Join(dir, "jobs", "job_1", "tmp", "thumbnail-att_1.partial") {
		t.Fatalf("partial = %s", partial)
	}
}

func TestPublishDoesNotClobber(t *testing.T) {
	dir := t.TempDir()
	stable := filepath.Join(dir, "normalize.png")
	first := filepath.Join(dir, "first.partial")
	second := filepath.Join(dir, "second.partial")
	if err := os.WriteFile(first, []byte("first-bytes"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := Publish(first, stable); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(first); !os.IsNotExist(err) {
		t.Fatalf("partial still present: %v", err)
	}
	if err := os.WriteFile(second, []byte("second-bytes"), 0o644); err != nil {
		t.Fatal(err)
	}
	err := Publish(second, stable)
	if err != ErrExists {
		t.Fatalf("second publish err = %v", err)
	}
	got, err := os.ReadFile(stable)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "first-bytes" {
		t.Fatalf("stable was overwritten: %q", got)
	}
	if _, err := os.Stat(second); err != nil {
		t.Fatalf("rejected partial was removed: %v", err)
	}
}

func TestValidateAcceptsPipelinePNG(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "src.png")
	writePNG(t, src, 600, 300)
	partial := filepath.Join(dir, "norm.partial")
	if err := Normalize(src, partial); err != nil {
		t.Fatal(err)
	}
	stable := filepath.Join(dir, "normalize.png")
	if err := Publish(partial, stable); err != nil {
		t.Fatal(err)
	}
	hash, err := Validate("normalize", stable)
	if err != nil {
		t.Fatal(err)
	}
	sum, err := HashFile(stable)
	if err != nil {
		t.Fatal(err)
	}
	if hash != sum || len(hash) != 64 {
		t.Fatalf("hash = %s sum = %s", hash, sum)
	}
	f, err := os.Open(stable)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	img, err := png.Decode(f)
	if err != nil {
		t.Fatal(err)
	}
	b := img.Bounds()
	if b.Dx() != 512 || b.Dy() != 256 {
		t.Fatalf("normalized bounds = %v", b)
	}
}

func TestValidateRejectsGarbage(t *testing.T) {
	dir := t.TempDir()
	garbage := filepath.Join(dir, "garbage")
	if err := os.WriteFile(garbage, []byte("this is not an image"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Validate("normalize", garbage); err == nil {
		t.Fatal("validate accepted garbage png")
	}
	if _, err := Validate("manifest", garbage); err == nil {
		t.Fatal("validate accepted garbage manifest")
	}
	empty := filepath.Join(dir, "empty.png")
	if err := os.WriteFile(empty, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Validate("thumbnail", empty); err == nil {
		t.Fatal("validate accepted empty file")
	}
}

func writePNG(t *testing.T, path string, w, h int) {
	t.Helper()
	img := image.NewNRGBA(image.Rect(0, 0, w, h))
	for i := range img.Pix {
		img.Pix[i] = uint8(i)
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}
