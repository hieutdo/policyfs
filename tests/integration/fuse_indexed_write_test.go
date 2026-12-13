//go:build integration

package integration

import (
	"os"
	"syscall"
	"testing"

	"github.com/hieutdo/policyfs/internal/config"
	"github.com/stretchr/testify/require"
)

// TestIndexedWriteTargets verifies placement and errno through a mounted filesystem.
func TestIndexedWriteTargets(t *testing.T) {
	t.Run("should skip indexed storage before first_found", func(t *testing.T) {
		cfg := createIndexedCfg()
		cfg.RoutingRules = []config.RoutingRule{{Match: "**", Targets: cfg.Targets, WritePolicy: "first_found"}}
		withMountedFS(t, cfg, func(env *MountedFS) {
			require.NoError(t, os.Mkdir(env.MountPath("newdir"), 0755))
			require.DirExists(t, env.StoragePath("ssd1", "newdir"))
			require.NoDirExists(t, env.StoragePath("hdd1", "newdir"))
		})
	})
	t.Run("should ignore an indexed parent before most_free and preserve reads", func(t *testing.T) {
		cfg := createIndexedCfg()
		cfg.StorageGroups = map[string][]string{"pool": cfg.Targets}
		cfg.RoutingRules = []config.RoutingRule{{Match: "**", Targets: []string{"pool"}, WritePolicy: "most_free", PathPreserving: true}}
		withMountedFS(t, cfg, func(env *MountedFS) {
			env.MustCreateFileInStoragePath(t, []byte("old"), "hdd1", "library/old")
			mustRunPFS(t, env, "index", env.MountName)
			old := env.MountPath("library/old")
			data, err := os.ReadFile(old)
			require.NoError(t, err)
			require.Equal(t, "old", string(data))
			require.ErrorIs(t, os.WriteFile(old, []byte("bad"), 0644), syscall.EROFS)
			require.NoError(t, os.WriteFile(env.MountPath("library/new"), []byte("new"), 0644))
			require.Equal(t, []byte("new"), env.MustReadFileInStoragePath(t, "ssd1", "library/new"))
			require.NoFileExists(t, env.StoragePath("hdd1", "library/new"))
			require.NoError(t, syscall.Mkfifo(env.MountPath("pipe"), 0600))
			require.FileExists(t, env.StoragePath("ssd1", "pipe"))
			require.NoError(t, os.Symlink("library/new", env.MountPath("link")))
			dest, err := os.Readlink(env.StoragePath("ssd1", "link"))
			require.NoError(t, err)
			require.Equal(t, "library/new", dest)
		})
	})

	t.Run("should return ENOSPC when only indexed storage has space", func(t *testing.T) {
		cfg := createIndexedCfg()
		cfg.Storages[0].MinFreeGB = 1e9
		withMountedFS(t, cfg, func(env *MountedFS) {
			require.ErrorIs(t, os.Mkdir(env.MountPath("full"), 0755), syscall.ENOSPC)
		})
	})

	t.Run("should mount indexed storage alone and reject creation", func(t *testing.T) {
		withMountedFS(t, createIndexedOnlyCfg(), func(env *MountedFS) {
			require.ErrorIs(t, os.Mkdir(env.MountPath("newdir"), 0755), syscall.EROFS)
			require.ErrorIs(t, os.WriteFile(env.MountPath("new"), nil, 0644), syscall.EROFS)
			require.ErrorIs(t, syscall.Mkfifo(env.MountPath("pipe"), 0600), syscall.EROFS)
		})
	})
}

// TestStatfsIndexedStorage verifies that pooled capacity excludes indexed storage.
func TestStatfsIndexedStorage(t *testing.T) {
	for _, mode := range []string{"mount_pooled_targets", "path_pooled_targets"} {
		t.Run("should exclude indexed storage from "+mode, func(t *testing.T) {
			cfg := createIndexedCfg()
			cfg.Statfs = &config.StatfsConfig{Reporting: mode}
			withMountedFS(t, cfg, func(env *MountedFS) {
				want := mustStatfs(t, env.StorageRoot("ssd1"))
				got := mustStatfs(t, env.MountPoint)
				require.LessOrEqual(t, blocksDiff(got.Blocks, want.Blocks), statfsDelta)
			})
		})
	}
	t.Run("should report zero writable capacity for indexed storage alone", func(t *testing.T) {
		withMountedFS(t, createIndexedOnlyCfg(), func(env *MountedFS) {
			got := mustStatfs(t, env.MountPoint)
			require.Zero(t, got.Bavail)
			require.Zero(t, got.Blocks)
		})
	})
}

// TestStatfsIndexedFallback verifies that a failed SSD cannot expose archive capacity.
func TestStatfsIndexedFallback(t *testing.T) {
	for _, tc := range []struct {
		name      string
		onError   string
		secondSSD bool
	}{
		{"should skip an unavailable SSD before falling back to loopback", "fallback_effective_target", true},
		{"should exclude indexed loopback when the only SSD fails", "fallback_loopback", false},
		{"should exclude indexed loopback when all writable roots fail", "ignore_failed", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := createIndexedCfg()
			cfg.Storages[0], cfg.Storages[1] = cfg.Storages[1], cfg.Storages[0]
			cfg.Statfs = &config.StatfsConfig{Reporting: "mount_pooled_targets", OnError: tc.onError}
			if tc.secondSSD {
				cfg.Storages = append(cfg.Storages, IntegrationStorage{ID: "ssd2", BasePath: "/mnt/ssd2/pfs-integration"})
				cfg.Targets = append(cfg.Targets, "ssd2")
			}
			withMountedFS(t, cfg, func(env *MountedFS) {
				root := env.StorageRoot("ssd1")
				require.NoError(t, os.Rename(root, root+".gone"))
				t.Cleanup(func() { require.NoError(t, os.Rename(root+".gone", root)) })

				got := mustStatfs(t, env.MountPoint)
				if tc.secondSSD {
					want := mustStatfs(t, env.StorageRoot("ssd2"))
					require.LessOrEqual(t, blocksDiff(got.Blocks, want.Blocks), statfsDelta)
				} else {
					require.Zero(t, got.Blocks)
					require.Zero(t, got.Bavail)
				}
			})
		})
	}
}
