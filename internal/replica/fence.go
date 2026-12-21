package replica

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
)

// Fence tells the leader in cfg that a leader at epoch exists, with
// POST /v1/replication/fence, and reports whether it confirmed it is
// fenced: from then on it refuses every write. A promoted follower calls
// it on the leader it copied. The old leader is often down, which is why
// it is being replaced; it then fences itself when it comes back and the
// first replication request carrying the new epoch reaches it.
func Fence(ctx context.Context, cfg Config, epoch uint64) (bool, error) {
	cfg, err := normalize(cfg)
	if err != nil {
		return false, err
	}
	body, _ := json.Marshal(map[string]uint64{"epoch": epoch})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.Leader+"/v1/replication/fence", bytes.NewReader(body))
	if err != nil {
		return false, err
	}
	req.Header.Set("Authorization", "Bearer "+cfg.Key)
	req.Header.Set("Content-Type", "application/json")
	resp, err := cfg.Client.Do(req)
	if err != nil {
		return false, fmt.Errorf("telling the old leader of epoch %d: %w", epoch, err)
	}
	defer resp.Body.Close()
	var out struct {
		Fenced bool `json:"fenced"`
		Error  struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&out); err != nil && resp.StatusCode == http.StatusOK {
		return false, fmt.Errorf("the old leader's answer to the fence: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return false, fmt.Errorf("the old leader answered %d %s to the fence: %s", resp.StatusCode, out.Error.Code, out.Error.Message)
	}
	if !out.Fenced {
		return false, fmt.Errorf("the old leader is not fenced by epoch %d: it is at that epoch or past it", epoch)
	}
	return true, nil
}
