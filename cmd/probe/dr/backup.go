package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
)

// jsSnapshotBackupMeta 保存 JetStream 原生快照 API 返回的配置与状态，用于原生还原。
type jsSnapshotBackupMeta struct {
	Config json.RawMessage `json:"config"`
	State  json.RawMessage `json:"state"`
}

// jsAPIError 解析 NATS JetStream API 响应中的错误字段。
type jsAPIError struct {
	Code        int    `json:"code"`
	ErrCode     uint16 `json:"err_code"`
	Description string `json:"description"`
}

// BackupJetStreamStream 调用 JetStream 原生 $JS.API.STREAM.SNAPSHOT.<stream> 协议热备流数据到 tar 文件与元数据文件。
func BackupJetStreamStream(ctx context.Context, nc *nats.Conn, streamName, tarPath, metaPath string) (int64, error) {
	deliverSubj := nats.NewInbox()
	sub, err := nc.SubscribeSync(deliverSubj)
	if err != nil {
		return 0, err
	}
	defer sub.Unsubscribe()
	if err := nc.Flush(); err != nil {
		return 0, err
	}

	reqBody, err := json.Marshal(server.JSApiStreamSnapshotRequest{
		DeliverSubject: deliverSubj,
		NoConsumers:    false,
		ChunkSize:      128 * 1024,
		CheckMsgs:      true,
	})
	if err != nil {
		return 0, err
	}

	respMsg, err := nc.RequestWithContext(ctx, fmt.Sprintf("$JS.API.STREAM.SNAPSHOT.%s", streamName), reqBody)
	if err != nil {
		return 0, fmt.Errorf("发送快照请求失败: %w", err)
	}
	var snapResp struct {
		Error  *jsAPIError     `json:"error,omitempty"`
		Config json.RawMessage `json:"config"`
		State  json.RawMessage `json:"state"`
	}
	if err := json.Unmarshal(respMsg.Data, &snapResp); err != nil {
		return 0, fmt.Errorf("解析快照响应失败: %w", err)
	}
	if snapResp.Error != nil {
		return 0, fmt.Errorf("JetStream 快照报错 [%d/%d]: %s", snapResp.Error.Code, snapResp.Error.ErrCode, snapResp.Error.Description)
	}

	metaBytes, err := json.MarshalIndent(jsSnapshotBackupMeta{
		Config: snapResp.Config,
		State:  snapResp.State,
	}, "", "  ")
	if err != nil {
		return 0, err
	}
	if err := os.WriteFile(metaPath, metaBytes, 0o600); err != nil {
		return 0, err
	}

	out, err := os.Create(tarPath)
	if err != nil {
		return 0, err
	}
	defer out.Close()

	var written int64
	for {
		msg, err := sub.NextMsgWithContext(ctx)
		if err != nil {
			return written, fmt.Errorf("接收快照分块失败: %w", err)
		}
		if len(msg.Data) == 0 {
			// EOF 分块
			if msg.Reply != "" {
				_ = msg.Respond(nil)
			}
			break
		}
		n, err := out.Write(msg.Data)
		written += int64(n)
		if err != nil {
			return written, err
		}
		if msg.Reply != "" {
			if err := msg.Respond(nil); err != nil {
				return written, fmt.Errorf("回复快照流控分块失败: %w", err)
			}
		}
	}
	if err := out.Sync(); err != nil {
		return written, err
	}
	return written, nil
}

// RestoreJetStreamStream 调用 JetStream 原生 $JS.API.STREAM.RESTORE.<stream> 协议将快照还原至新实例。
func RestoreJetStreamStream(ctx context.Context, nc *nats.Conn, streamName, tarPath, metaPath string) error {
	metaBytes, err := os.ReadFile(metaPath)
	if err != nil {
		return err
	}
	var meta jsSnapshotBackupMeta
	if err := json.Unmarshal(metaBytes, &meta); err != nil {
		return err
	}
	reqBytes, err := json.Marshal(meta)
	if err != nil {
		return err
	}
	respMsg, err := nc.RequestWithContext(ctx, fmt.Sprintf("$JS.API.STREAM.RESTORE.%s", streamName), reqBytes)
	if err != nil {
		return fmt.Errorf("发送还原请求失败: %w", err)
	}
	var restoreResp struct {
		Error          *jsAPIError `json:"error,omitempty"`
		DeliverSubject string      `json:"deliver_subject"`
	}
	if err := json.Unmarshal(respMsg.Data, &restoreResp); err != nil {
		return fmt.Errorf("解析还原响应失败: %w", err)
	}
	if restoreResp.Error != nil {
		return fmt.Errorf("JetStream 还原初始化报错 [%d/%d]: %s", restoreResp.Error.Code, restoreResp.Error.ErrCode, restoreResp.Error.Description)
	}
	if restoreResp.DeliverSubject == "" {
		return fmt.Errorf("JetStream 还原未返回 deliver_subject")
	}

	in, err := os.Open(tarPath)
	if err != nil {
		return err
	}
	defer in.Close()

	buf := make([]byte, 128*1024)
	for {
		n, rerr := in.Read(buf)
		if n > 0 {
			ack, err := nc.RequestWithContext(ctx, restoreResp.DeliverSubject, buf[:n])
			if err != nil {
				return fmt.Errorf("发送还原分块失败: %w", err)
			}
			if len(ack.Data) > 0 {
				var chunkErr struct {
					Error *jsAPIError `json:"error,omitempty"`
				}
				if json.Unmarshal(ack.Data, &chunkErr) == nil && chunkErr.Error != nil {
					return fmt.Errorf("还原分块报错: %s", chunkErr.Error.Description)
				}
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return rerr
		}
	}

	// 发送空分块标志还原结束，并核验最终 CreateResponse
	finalResp, err := nc.RequestWithContext(ctx, restoreResp.DeliverSubject, nil)
	if err != nil {
		return fmt.Errorf("发送还原结束标志失败: %w", err)
	}
	var doneResp struct {
		Error *jsAPIError `json:"error,omitempty"`
	}
	if err := json.Unmarshal(finalResp.Data, &doneResp); err != nil {
		return fmt.Errorf("解析还原结束响应失败: %w", err)
	}
	if doneResp.Error != nil {
		return fmt.Errorf("还原提交报错 [%d/%d]: %s", doneResp.Error.Code, doneResp.Error.ErrCode, doneResp.Error.Description)
	}
	return nil
}

// StartDRNatsServer 启动隔离 DR 演练用嵌入式 NATS 2.12 实例。
func StartDRNatsServer(storeDir string) (*server.Server, error) {
	s, err := server.NewServer(&server.Options{
		Host:       "127.0.0.1",
		Port:       -1,
		JetStream:  true,
		StoreDir:   storeDir,
		SyncAlways: true,
		NoLog:      true,
		NoSigs:     true,
	})
	if err != nil {
		return nil, err
	}
	go s.Start()
	if !s.ReadyForConnections(10 * time.Second) {
		s.Shutdown()
		return nil, fmt.Errorf("DR NATS 启动超时")
	}
	return s, nil
}
