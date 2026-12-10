package server

import "golang.org/x/sys/windows"

func blockLentRemoval(path string) (func(), error) {
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return nil, err
	}
	// 別の利用者が貸し出しファイルを開いたまま, FILE_SHARE_DELETE を許さない場合を再現する.
	f, err := windows.CreateFile(name, windows.GENERIC_READ, windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE, nil, windows.OPEN_EXISTING, windows.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		return nil, err
	}
	return func() { _ = windows.CloseHandle(f) }, nil
}
