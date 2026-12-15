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

import "errors"

var ErrExists = errors.New("artifact exists")

func StablePath(scratch, jobID, step string) (abs string, rel string, err error) {
	return "", "", errors.New("imagepipe not implemented")
}

func PartialPath(scratch, jobID, step, attemptID string) (string, error) {
	return "", errors.New("imagepipe not implemented")
}

func Normalize(srcPath, partialPath string) error {
	return errors.New("imagepipe not implemented")
}

func Thumbnail(srcPath, partialPath string) error {
	return errors.New("imagepipe not implemented")
}

func WriteManifest(jobID, inputPath, normalizePath, thumbnailPath, partialPath string) error {
	return errors.New("imagepipe not implemented")
}

func Validate(step, path string) (hash string, err error) {
	return "", errors.New("imagepipe not implemented")
}

func Publish(partialPath, stablePath string) error {
	return errors.New("imagepipe not implemented")
}

func HashFile(path string) (string, error) {
	return "", errors.New("imagepipe not implemented")
}

func Quarantine(path string, token int64) (string, error) {
	return "", errors.New("imagepipe not implemented")
}
