package commands

import (
	"fmt"
	"os"

	"github.com/justnsmith/distributed-kv-storage/cli/internal/client"
	"github.com/justnsmith/distributed-kv-storage/cli/internal/output"
	"github.com/spf13/cobra"
)

var scanCmd = &cobra.Command{
	Use:   "scan <startKey> <endKey>",
	Short: "Scan all keys in an inclusive range",
	Long: `Retrieve all key-value pairs where startKey <= key <= endKey.

Both bounds are inclusive. Results are returned in lexicographic order.

Examples:
  kv scan user:1 user:9
  kv scan a z
  kv scan "" "~"`,
	Args: cobra.ExactArgs(2),
	Run: func(cmd *cobra.Command, args []string) {
		startKey := args[0]
		endKey := args[1]

		c := client.NewClient(cfg.Server.Host, cfg.Server.Port, cfg.Server.GetTimeout())

		if err := c.Connect(); err != nil {
			formatter.PrintError(fmt.Sprintf("failed to connect: %v", err))
			os.Exit(1)
		}
		defer func() { _ = c.Close() }()

		resp, err := c.Scan(startKey, endKey)
		if err != nil {
			formatter.PrintError(fmt.Sprintf("failed to scan: %v", err))
			os.Exit(1)
		}

		if !resp.Success {
			formatter.PrintError(resp.Message)
			os.Exit(1)
		}

		entries := make([]output.ScanResultEntry, 0, len(resp.Entries))
		for _, e := range resp.Entries {
			entries = append(entries, output.ScanResultEntry{Key: e.Key, Value: e.Value})
		}

		formatter.PrintScanResults(startKey, endKey, entries)
	},
}
