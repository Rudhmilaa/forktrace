package demoinput

import (
	"image/png"
	"os"
	"path/filepath"
	"testing"
)

func TestSampleDecodes(t *testing.T) {
	path := filepath.Join("..", "..", "demo", "sample.png")
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	img, err := png.Decode(f)
	if err != nil {
		t.Fatal(err)
	}
	b := img.Bounds()
	if b.Dx() != 320 || b.Dy() != 240 {
		t.Fatalf("sample bounds = %v", b)
	}
}
