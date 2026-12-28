package mesh

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
	"sync"
	"testing"
	"time"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
)

func TestWatchBeaconsCancelConcurrentPublishNoRace(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("生成测试密钥失败: %v", err)
	}
	tr := startStandaloneTransport(t, pub, priv)

	pubCtx, pubCancel := context.WithCancel(context.Background())
	defer pubCancel()

	// 持续高频发送心跳信标，制造与订阅取消之间的并发竞争窗口。
	var pubWG sync.WaitGroup
	for p := range 3 {
		pubWG.Add(1)
		go func(worker int) {
			defer pubWG.Done()
			for i := 0; pubCtx.Err() == nil; i++ {
				_ = tr.SendBeacon(pubCtx, &nervv1.NodeBeacon{
					NodeId:   fmt.Sprintf("node-%d", worker),
					Hostname: fmt.Sprintf("host-%d-%d", worker, i),
				})
			}
		}(p)
	}

	// 并发高频创建 WatchBeacons 订阅并在消息洪流中随机取消，验证 -race 下零竞态、零 panic 且通道干净关闭。
	var subWG sync.WaitGroup
	for s := range 8 {
		subWG.Add(1)
		go func(id int) {
			defer subWG.Done()
			for round := range 12 {
				watchCtx, watchCancel := context.WithCancel(context.Background())
				ch, err := tr.WatchBeacons(watchCtx)
				if err != nil {
					watchCancel()
					t.Errorf("subscriber %d round %d WatchBeacons 失败: %v", id, round, err)
					return
				}
				// 读到首条信标或短暂等待后立即取消，最大化触发关通道与写入窗口重叠
				select {
				case <-ch:
				case <-time.After(2 * time.Millisecond):
				}
				watchCancel()
				// 必须能够迅速消费完剩余缓冲并观察到 ch 干净关闭
				drainDeadline := time.After(2 * time.Second)
				for closed := false; !closed; {
					select {
					case _, ok := <-ch:
						if !ok {
							closed = true
						}
					case <-drainDeadline:
						t.Errorf("subscriber %d round %d 取消后 WatchBeacons 通道未关闭", id, round)
						return
					}
				}
			}
		}(s)
	}

	subWG.Wait()
	pubCancel()
	pubWG.Wait()
}

func TestWatchBeaconsClosesWhenTransportClosed(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("生成测试密钥失败: %v", err)
	}
	tr, err := NewTransport(Config{
		Role:            RoleStandalone,
		NodeID:          "node-close-test",
		OwnerID:         "alice",
		AuthorityID:     "hub1",
		StoreDir:        t.TempDir(),
		HubVerifyPubKey: pub,
		SequencerUser:   "seq",
		SequencerPassword: "seq",
		ClientUser:      "cli",
		ClientPassword:  "cli",
	})
	_ = priv
	if err != nil {
		t.Fatalf("NewTransport 失败: %v", err)
	}
	if err := tr.Start(context.Background()); err != nil {
		t.Fatalf("Start 失败: %v", err)
	}

	ch, err := tr.WatchBeacons(context.Background())
	if err != nil {
		t.Fatalf("WatchBeacons 失败: %v", err)
	}

	if err := tr.Close(context.Background()); err != nil {
		t.Fatalf("Close 失败: %v", err)
	}

	select {
	case _, ok := <-ch:
		if ok {
			t.Fatal("Transport 关闭后通道应关闭而非继续产出消息")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Transport 关闭后 WatchBeacons 通道未在时限内关闭")
	}
}
