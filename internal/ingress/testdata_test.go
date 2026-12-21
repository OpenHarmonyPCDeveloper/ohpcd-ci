package ingress

// 夹具副本：testdata/atomgit（AtomGit 的几种事件）与 testdata/repos（本地托管平台用的示例仓库）是
// Go 模块自己的夹具，测试直接读它们。
// 这里核对两份副本结构完整：每个事件夹具都读得出来、都是 JSON 对象，示例仓库的两份 workflow 都在、没有空目录。
// 真值文件（*_truth.json、api_truth.json.gz）是对着 Python 版录下的固定回归基线，由各自的测试核对，不在这一组里。

import (
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

// listFilesDeep：dir 下全部普通文件（含子目录，相对路径，/ 分隔，排好序）。
func listFilesDeep(t *testing.T, dir string) []string {
	t.Helper()
	var names []string
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		names = append(names, filepath.ToSlash(rel))
		return nil
	})
	if err != nil {
		t.Fatalf("列 %s: %v", dir, err)
	}
	slices.Sort(names)
	return names
}

func TestFixtureCopiesAreComplete(t *testing.T) {
	fixtures := listFilesDeep(t, filepath.Join(testdataDir, "atomgit"))
	if len(fixtures) == 0 {
		t.Fatalf("%s 下没有事件夹具", filepath.Join(testdataDir, "atomgit"))
	}
	for _, name := range fixtures {
		raw, err := os.ReadFile(filepath.Join(testdataDir, "atomgit", filepath.FromSlash(name)))
		if err != nil {
			t.Errorf("读夹具 %s: %v", name, err)
			continue
		}
		var v any
		if err := json.Unmarshal(raw, &v); err != nil {
			t.Errorf("夹具 %s 不是 JSON: %v", name, err)
			continue
		}
		if _, ok := v.(map[string]any); !ok {
			t.Errorf("夹具 %s 的顶层不是 JSON 对象", name)
		}
	}

	// 示例仓库：测试把它整棵拷进本地托管平台的根目录，两份 workflow 都得在
	repo := filepath.Join(testdataDir, "repos", filepath.FromSlash(testRepo))
	for _, want := range []string{ciWorkflow, releaseWorkflow} {
		if _, err := os.Stat(filepath.Join(repo, filepath.FromSlash(want))); err != nil {
			t.Errorf("示例仓库里没有 %s: %v", want, err)
		}
	}
	// 没有空目录（空目录等于夹具缺了内容）
	err := filepath.WalkDir(filepath.Join(testdataDir, "repos"), func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() {
			return nil
		}
		entries, err := os.ReadDir(path)
		if err != nil {
			return err
		}
		if len(entries) == 0 {
			t.Errorf("%s 是空目录", path)
		}
		return nil
	})
	if err != nil {
		t.Errorf("列 %s: %v", filepath.Join(testdataDir, "repos"), err)
	}
}
