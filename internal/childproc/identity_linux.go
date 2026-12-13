package childproc

import (
	"bytes"
	"fmt"
	"os"
	"strings"
)

// identify は, プロセス pid の実行ファイルのパスと開始時刻を返す. /proc の開始時刻は起動からの経過時間なので, OS の起動ごとに変わる識別子を付与する.
func identify(pid int) (identity, error) {
	path, err := os.Readlink(fmt.Sprintf("/proc/%d/exe", pid))
	if err != nil {
		return identity{}, err
	}
	stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return identity{}, err
	}
	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return identity{}, err
	}
	// 2 番目の項目の名前は, 空白や括弧を含むことがある. 開始時刻は 22 番目.
	fields := strings.Fields(string(stat[bytes.LastIndexByte(stat, ')')+1:]))
	if len(fields) < 20 {
		return identity{}, fmt.Errorf("/proc/%d/stat の形式が不明です", pid)
	}
	// プロダクトを更新すると, 動いているプロセスの実行ファイルは削除済み扱いになる.
	return identity{path: strings.TrimSuffix(path, " (deleted)"), start: strings.TrimSpace(string(boot)) + " " + fields[19]}, nil
}
