package client

import (
	"fmt"
	"strconv"
	"strings"
)

// Response represents a server response
type Response struct {
	Success bool
	Message string
	Value   string // Only used for GET responses
}

// ScanEntry holds a single key-value pair from a SCAN response
type ScanEntry struct {
	Key   string
	Value string
}

// ScanResponse holds the results of a SCAN command
type ScanResponse struct {
	Success bool
	Message string
	Entries []ScanEntry
}

// parseResponse parses a server response line
// Response format:
//
//	+OK message      - Success response
//	+VALUE data      - GET response with value
//	-ERR message     - Error response
func parseResponse(line string) (*Response, error) {
	line = strings.TrimSpace(line)

	if len(line) == 0 {
		return nil, fmt.Errorf("empty response")
	}

	switch line[0] {
	case '+':
		// Success response: +OK message or +VALUE data
		parts := strings.SplitN(line[1:], " ", 2)
		if len(parts) < 1 {
			return nil, fmt.Errorf("malformed response: %s", line)
		}

		resp := &Response{Success: true}

		if parts[0] == "VALUE" && len(parts) == 2 {
			// GET response with value
			resp.Value = parts[1]
			resp.Message = "OK"
		} else if len(parts) == 2 {
			// Other success response with message
			resp.Message = parts[1]
		} else {
			// Success response with just status
			resp.Message = parts[0]
		}

		return resp, nil

	case '-':
		// Error response: -ERR message
		parts := strings.SplitN(line[1:], " ", 2)
		if len(parts) < 2 {
			return &Response{Success: false, Message: line[1:]}, nil
		}
		return &Response{Success: false, Message: parts[1]}, nil

	default:
		return nil, fmt.Errorf("unknown response format: %s", line)
	}
}

// parseScanResponse parses a multi-line SCAN response using the provided reader.
// Wire format:
//
//	*<count>\r\n
//	key1\r\n
//	val1\r\n
//	key2\r\n
//	val2\r\n
//	...
//
// On error the first line starts with '-'.
func parseScanResponse(firstLine string, readLine func() (string, error)) (*ScanResponse, error) {
	firstLine = strings.TrimSpace(firstLine)

	if len(firstLine) == 0 {
		return nil, fmt.Errorf("empty scan response")
	}

	if firstLine[0] == '-' {
		parts := strings.SplitN(firstLine[1:], " ", 2)
		msg := firstLine[1:]
		if len(parts) == 2 {
			msg = parts[1]
		}
		return &ScanResponse{Success: false, Message: msg}, nil
	}

	if firstLine[0] != '*' {
		return nil, fmt.Errorf("unexpected scan response format: %s", firstLine)
	}

	count, err := strconv.Atoi(firstLine[1:])
	if err != nil {
		return nil, fmt.Errorf("invalid scan count: %s", firstLine)
	}

	entries := make([]ScanEntry, 0, count)
	for i := 0; i < count; i++ {
		key, err := readLine()
		if err != nil {
			return nil, fmt.Errorf("failed to read scan key %d: %w", i, err)
		}
		val, err := readLine()
		if err != nil {
			return nil, fmt.Errorf("failed to read scan value %d: %w", i, err)
		}
		entries = append(entries, ScanEntry{Key: key, Value: val})
	}

	return &ScanResponse{Success: true, Entries: entries}, nil
}

// formatCommand formats a command string for sending to the server
// All commands are terminated with \r\n
func formatCommand(cmd string) string {
	return cmd + "\r\n"
}

// Command types supported by the protocol
const (
	CommandPut    = "PUT"
	CommandGet    = "GET"
	CommandDelete = "DELETE"
	CommandScan   = "SCAN"
	CommandPing   = "PING"
	CommandQuit   = "QUIT"
	CommandStatus = "STATUS"
)
