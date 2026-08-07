package updater

import (
	"context"
)

// DirectRelease is the centrally authorized target stored with a direct job.
type DirectRelease struct {
	Version string `json:"version"`
}

func (release DirectRelease) Validate() error {
	if _, err := parseCanonicalServerVersion("target_version", release.Version); err != nil {
		return err
	}
	return nil
}

// DirectJobRuntime reads the host-owned current version. Central authorization
// supplies only a canonical target version; callers cannot select a repository,
// image digest, command, or path.
type DirectJobRuntime interface {
	CurrentVersion(context.Context) (string, error)
}
