package childextension

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// begin は, 動いている子プロセスを, 無ければ起動して返し, 呼び出しにハンドルを貸し出す. end を呼ぶまで, 子プロセスをアイドルとみなさない.
func (p *Proxy) begin(ctx context.Context, handle any) (c *child, callID string, end func(), err error) {
	select {
	case p.turn <- struct{}{}:
	case <-ctx.Done():
		return nil, "", nil, ctx.Err()
	}
	defer func() { <-p.turn }()
	if err := ctx.Err(); err != nil {
		return nil, "", nil, err
	}
	if c, err = p.running(ctx); err != nil {
		return nil, "", nil, err
	}
	callID, endLending := c.handles.lend(handle)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.active++
	return c, callID, sync.OnceFunc(func() {
		endLending()
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.active--; c.active == 0 && !c.broken.Load() {
			c.idleSince = time.Now()
			if c.idle == nil {
				c.idle = time.AfterFunc(p.cfg.IdleTimeout, func() { p.stopIdle(c) })
			} else {
				c.idle.Reset(p.cfg.IdleTimeout)
			}
		}
	}), nil
}

// running は, 動いている子プロセスを返す. 失敗が続いていれば, 次に起動してよい時刻まで起動しない. p.turn を持って呼ぶ.
func (p *Proxy) running(ctx context.Context) (*child, error) {
	if p.shutdown.Err() != nil {
		return nil, errors.New("プロキシは閉じられています")
	}
	if p.current != nil {
		if !p.current.broken.Load() {
			return p.current, nil
		}
		p.current = nil
		p.failed()
	}
	if wait := time.Until(p.retryAt); wait > 0 {
		return nil, restartWait{wait}
	}
	started, err := p.start(ctx)
	if err != nil {
		p.failed()
		return nil, err
	}
	p.current = started
	return started, nil
}

type restartWait struct{ time.Duration }

func (e restartWait) Error() string {
	return fmt.Sprintf("失敗が続いているので, 起動し直すまで %v 待ちます", e.Duration)
}

// failed は, 起動の失敗かクラッシュを数え, 次に起動するまでの時間を決める. 1 回目の後はすぐに起動し, その後は RestartDelay から倍に延ばし続ける. 止めたままにはしないので, 原因が直れば, サーバを再起動しなくても使えるようになる. 呼び出しが成功すると, 数え直す.
func (p *Proxy) failed() {
	if n := p.failures.Add(1); n > 1 {
		p.retryAt = time.Now().Add(p.cfg.RestartDelay << (n - 2))
	}
}

// lost は, 接続が切れた子プロセスを使えなくし, アイドルタイマを止める.
func (c *child) lost() {
	c.broken.Store(true)
	close(c.disconnected)
	// broken を設定してから止めるので, 終わったばかりの呼び出しがタイマを再び動かすことはない.
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.idle != nil {
		c.idle.Stop()
	}
}

// stopIdle は, IdleTimeout の間使われなかった子プロセスを止める. 次に必要になった時に起動する.
func (p *Proxy) stopIdle(c *child) {
	p.turn <- struct{}{}
	defer func() { <-p.turn }()
	// active は p.turn を持っている時にだけ増えるので, 確認した後に呼び出しが始まることはない. 発火したタイマが p.turn を待つ間に, 別の呼び出しが始まって終わることがあるので, idleSince も確かめる.
	c.mu.Lock()
	idle := c.active == 0 && time.Since(c.idleSince) >= p.cfg.IdleTimeout
	c.mu.Unlock()
	if idle && p.current == c && !c.broken.Load() {
		p.current = nil
		c.process.Stop()
	}
}
