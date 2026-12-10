package blobstore

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
)

// LocalStore は, Backend をローカルディスク上のファイルとして実装する.
type LocalStore struct {
	root string
}

// LocalStore が Backend を満たさなくなったら, ここでコンパイルエラーになる.
var _ Backend = (*LocalStore)(nil)

// NewLocalStore は, root の下に blob を保存する LocalStore を返す.
func NewLocalStore(root string) *LocalStore {
	return &LocalStore{root: root}
}

// Put は, 同じファイルシステム上の一時ディレクトリ (root/.tmp/) に data を書き込み, 書き込みを終えてから最終的なパスへ置く. 置く操作は同じファイルシステム内でのみアトミックなので, システムの一時ディレクトリ (os.TempDir) は使用しない.
//
// 置く操作は, 最終的なパスが既にあれば失敗する操作 (POSIX ではハードリンクの作成, Windows では置き換えを許さない MoveFile) を使う. 既にあれば置き換えずに false を返す. 存在の確認と配置が1つの操作なので, 保存先を共有する別の LocalStore や別のプロセスとの間でも, 同じ sum に true を返すのは1つだけになる. 転送の間はロックを持たないので, 止まった Put が同じ sum への他の Put を待たせることは無い. ハードリンクを使えないファイルシステムでの扱いは placeTemp に書いた.
//
// blob を置く前にファイルを fsync し, 成功を返す前に配置先のディレクトリを fsync する. 既に blob があり false を返す場合も, 先に blob を置いた Put がまだディレクトリを fsync していない可能性があるため, 自分で fsync する. ディレクトリを作成する時は, その親ディレクトリも fsync する. Windows でのディレクトリ同期の扱いは syncDir に書いた.
//
// blob は読み取り専用 (0444) で作成する. 名前は中身の SHA-256 なので, 作成後に中身が書き換えられると, 名前との不一致を検知できなくなる. 書き込みを終えたら fsync の前に, 一時ファイルの段階でパーミッションを 0444 に変更するので, 書き込み可能な blob が最終的なパスに存在することは無い. Windows では読み取り専用の属性が付く. ネイティブクライアントはそれを使用するユーザとして動作し, そのユーザは Lyell を実行するユーザと異なる場合があるため, 他のユーザも blob を読み取れる.
//
// LocalStore は保存先が1つであり, 書き込みのオプションを一切サポートしないため, opts は使用しない.
func (s *LocalStore) Put(ctx context.Context, sum Sum, data io.Reader, _ ...PutOption) (created bool, err error) {
	return s.write(ctx, data, func() Sum { return sum })
}

// Write は, 名前が決まる前から書き込むことを除き, Put と同じ.
func (s *LocalStore) Write(ctx context.Context, data io.Reader, name func() Sum, _ ...PutOption) error {
	_, err := s.write(ctx, data, name)
	return err
}

// write は, Put と Write の本体. data を最後まで読んでから name を呼び, その名前の場所に置く.
func (s *LocalStore) write(ctx context.Context, data io.Reader, name func() Sum) (created bool, err error) {
	// 一時ディレクトリより先に, 保存先そのものを永続化する形で作成する.
	if err := mkdirAllDurable(s.root); err != nil {
		return false, err
	}
	stagingDir := filepath.Join(s.root, ".tmp")
	if err := os.MkdirAll(stagingDir, 0o755); err != nil {
		return false, err
	}

	tmp, err := os.CreateTemp(stagingDir, "put-*")
	if err != nil {
		return false, err
	}
	tmpPath := tmp.Name()
	// 置き終えた後も, ハードリンクで置いた時や既にあった時は一時ファイルの名前が残るので, ここで消す. rename で置いた時は既に存在しないので, ここの削除は単にエラーを返すのみとなる (無視して差し支えない). 途中で失敗した場合も, ここで一時ファイルを削除する.
	defer func() { _ = removeTemp(tmpPath) }()

	if _, err := io.Copy(tmp, data); err != nil {
		_ = tmp.Close()
		return false, err
	}
	if err := tmp.Chmod(0o444); err != nil {
		_ = tmp.Close()
		return false, err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return false, err
	}
	if err := tmp.Close(); err != nil {
		return false, err
	}

	return s.placeSynced(ctx, name(), tmpPath)
}

// placeSynced は, 中身を fsync した読み取り専用の一時ファイルを, sum の blob として置き, 名前を永続化する.
func (s *LocalStore) placeSynced(ctx context.Context, sum Sum, tmpPath string) (created bool, err error) {
	finalPath := s.path(sum)
	if err := mkdirAllDurable(filepath.Dir(finalPath)); err != nil {
		return false, err
	}
	created, err = s.placeTemp(ctx, sum, tmpPath, finalPath)
	if err != nil {
		return false, err
	}
	if err := s.Sync(ctx, sum); err != nil {
		return false, err
	}
	return created, nil
}

// CheckPutOptions は, 必須のオプションがあれば拒否し, 任意のオプションは無視する. LocalStore は書き込みのオプションを一切サポートしないため.
func (s *LocalStore) CheckPutOptions(opts ...PutOption) error {
	for _, opt := range opts {
		if opt.Required() {
			return &UnsupportedOptionError{Option: opt, Reason: "LocalStore は書き込みのオプションをサポートしていない"}
		}
	}
	return nil
}

// Open は, sum の blob を読み取る ReadCloser を返す.
func (s *LocalStore) Open(_ context.Context, sum Sum) (io.ReadCloser, error) {
	return os.Open(s.path(sum))
}

// Size は, sum の blob のバイト数を返す. 存在しなければ fs.ErrNotExist をラップしたエラーを返す.
func (s *LocalStore) Size(_ context.Context, sum Sum) (int64, error) {
	fi, err := os.Stat(s.path(sum))
	if err != nil {
		return 0, err
	}
	return fi.Size(), nil
}

// syncBlobDir は syncDir. テストで, 配置先の同期に失敗する場合を再現するために差し替える.
var syncBlobDir = syncDir

// Sync は, blob の配置先のディレクトリを fsync する. Windows では何もしない.
func (s *LocalStore) Sync(_ context.Context, sum Sum) error {
	return syncBlobDir(filepath.Dir(s.path(sum)))
}

// path は, sum の blob のパスを root/sha256/<1〜2文字目>/<3〜4文字目>/<64文字全体> にする (Git LFS と同じ構成). 2文字ずつ2階層に分けるので, blob が約6700万件になるまで, 1つのディレクトリのエントリは1024件以下に収まる. ファイラやターミナルでの閲覧時に, 1つのディレクトリ内の表示件数が過大になるのを防ぐため. ファイル名をハッシュ全体とすることで, 表示されたファイル名をそのまま blob 名として利用可能にしている. "sha256" の階層は, 将来ハッシュアルゴリズムを変更した時に共存させられるようにするため.
func (s *LocalStore) path(sum Sum) string {
	h := sum.String()
	return filepath.Join(s.root, "sha256", h[0:2], h[2:4], h)
}

// mkdirAllDurable は, os.MkdirAll と同じく dir までのディレクトリを作成する. 違いは, 新しく作成したディレクトリごとに親ディレクトリを fsync すること. これを行わないと, 停電発生時にディレクトリごと消失し, その配下で fsync したファイルも失われる可能性がある.
//
// 同じプロセスの他の Put が作成し, 親ディレクトリの fsync がまだ済んでいないディレクトリを見つけた時も, 成功を返す前に fsync する (unsyncedDirs). 既に永続化されたディレクトリだけなら fsync しない. Put はこの関数が成功してから blob を置くので, 既にある blob の Sync で確かめ直す必要は無い.
func mkdirAllDurable(dir string) error {
	info, err := os.Stat(dir)
	if err == nil {
		if !info.IsDir() {
			return &os.PathError{Op: "mkdir", Path: dir, Err: errors.New("ディレクトリではないファイルが存在する")}
		}
		return unsyncedDirs.settle(dir)
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}

	parent := filepath.Dir(dir)
	if parent != dir {
		if err := mkdirAllDurable(parent); err != nil {
			return err
		}
	}
	unsyncedDirs.add(dir)
	// 他の Put が同じディレクトリを同時に作成していることがあるので, 既に存在する場合はエラーにしない.
	if err := makeDir(dir, 0o755); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	return unsyncedDirs.settle(dir)
}
