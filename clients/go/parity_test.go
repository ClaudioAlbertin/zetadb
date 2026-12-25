package zeta

import (
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"testing"

	pb "github.com/ClaudioAlbertin/zetadb/clients/go/internal/zetapb"
)

// These tests keep this client in step with the Rust one: they fail when
// one gains, loses or changes something that the other does not have. The
// rule is in CLAUDE.md, "Client libraries".

// repo reads a file of the repository, or skips the test outside it.
func repo(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "..", path))
	if os.IsNotExist(err) {
		if _, err := os.Stat("../../SPEC.md"); err != nil {
			t.Skip("not in Zeta's repository")
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// Every public method of the Rust client has one here, and the reverse.
func TestSameMethodsAsRust(t *testing.T) {
	// Where the names are not the same but for their case.
	renamed := map[string]string{
		"Client.connect":    "Connect",
		"Client.set_ttl":    "Client.SetTTL",
		"Client.session_ts": "Client.SessionTS",
		"Client.with_trace": "Client.WithTrace",
		"Scan.page":         "Client.ScanPage",
		"Subscription.next": "Subscription.Events",
	}
	onlyHere := map[string]bool{
		"Client.Close": true, // Rust closes a client with its last handle.
	}

	have := map[string]bool{"Connect": true}
	for _, v := range []any{&Client{}, &Admin{}, &Subscription{}} {
		ty := reflect.TypeOf(v)
		for i := range ty.NumMethod() {
			have[ty.Elem().Name()+"."+ty.Method(i).Name] = true
		}
	}
	// The writes of `Client` are listed in a macro: `put: Put (…`.
	item := regexp.MustCompile(`(?m)^impl (\w+) \{|^    pub (?:async )?fn (\w+)|^    (\w+): [A-Z]\w+ \(`)
	used := map[string]bool{}
	files, err := filepath.Glob("../../clients/rust/src/*.rs")
	if err != nil {
		t.Fatal(err)
	}
	found := 0
	repo(t, "clients/rust/src/lib.rs")
	for _, f := range files {
		if filepath.Base(f) == "raw.rs" {
			continue // Beneath the API.
		}
		ty := ""
		for _, m := range item.FindAllStringSubmatch(repo(t, strings.TrimPrefix(f, "../../")), -1) {
			if m[1] != "" {
				ty = m[1]
				continue
			}
			ty, method := ty, m[2]
			if m[3] != "" {
				ty, method = "Client", m[3]
			}
			if ty != "Client" && ty != "Admin" && ty != "Subscription" && ty+"."+method != "Scan.page" {
				continue
			}
			found++
			name, ok := renamed[ty+"."+method]
			if !ok {
				name = ty + "."
				for part := range strings.SplitSeq(method, "_") {
					name += strings.ToUpper(part[:1]) + part[1:]
				}
			}
			if !have[name] {
				t.Errorf("the Rust client's %s.%s has no counterpart %s here", ty, method, name)
			}
			used[name] = true
		}
	}
	if found < 20 {
		t.Fatalf("found only %d methods in the Rust client: has its source changed form?", found)
	}
	for name := range have {
		if !used[name] && !onlyHere[name] {
			t.Errorf("%s has no counterpart in the Rust client", name)
		}
	}
}

// The limits both clients rely on are the same.
func TestSameLimitsAsRust(t *testing.T) {
	for _, l := range []struct {
		file, name string
		here       uint64
	}{
		{"crates/zeta-core/src/limits.rs", "MAX_BATCH_OPS", maxBatchOps},
		{"crates/zeta-core/src/limits.rs", "SESSION_WINDOW", sessionWindow},
		{"crates/zeta-core/src/layout.rs", "META_RANGE", metaRange},
		{"crates/zeta-core/src/hlc.rs", "LOGICAL_BITS", logicalBits},
		{"crates/zeta-proto/src/lib.rs", "DEFAULT_REQUEST_BYTES", defaultRequestBytes},
		{"crates/zeta-proto/src/lib.rs", "FRAME_TAG", frameTag},
		{"clients/rust/src/subscribe.rs", "SUBSCRIPTION_CURSOR", subscriptionCursor},
	} {
		m := regexp.MustCompile(`const ` + l.name + `: \w+ = ([\w]+)(?: << (\d+))?;`).FindStringSubmatch(repo(t, l.file))
		if m == nil {
			t.Errorf("%s: no %s of the expected form", l.file, l.name)
			continue
		}
		v, err := strconv.ParseUint(strings.ReplaceAll(m[1], "_", ""), 0, 64)
		if err != nil {
			t.Error(err)
		}
		if m[2] != "" {
			by, _ := strconv.Atoi(m[2])
			v <<= by
		}
		if v != l.here {
			t.Errorf("%s is %d in %s, and %d here", l.name, v, l.file, l.here)
		}
	}
}

// Every error of the protocol has a kind here, so a new one is not reported
// as unknown.
func TestEveryErrorHasAKind(t *testing.T) {
	for n, name := range pb.ErrorCode_name {
		if _, ok := errorKinds[pb.ErrorCode(n)]; !ok && n != 0 {
			t.Errorf("%s has no kind of error", name)
		}
	}
}

// Every message the client converts by hand has the fields it knows, so a
// field added to the protocol is not silently left out.
func TestEveryFieldIsHandled(t *testing.T) {
	known := map[string]string{
		"Component":             "null bytes string i64 u64 f64 bool uuid timestamp",
		"Condition":             "version_is exists not_exists value_is",
		"Bound":                 "unbounded included excluded",
		"IndexKey":              "index key",
		"IndexDef":              "name unique",
		"CreateKeyspaceRequest": "name indexes changes",
		"CreateIndexRequest":    "keyspace index",
		"PutRequest":            "keyspace pk value replace_keys keys cond ttl_ms",
		"IncrementRequest":      "keyspace pk cond delta min max ttl_ms",
		"SetTtlRequest":         "keyspace pk ttl_ms cond",
		"AddKeysRequest":        "keyspace pk keys cond",
		"RemoveKeysRequest":     "keyspace pk keys cond",
		"DeleteRequest":         "keyspace pk cond",
		"TxnRequest":            "conditions ops",
		"TxnCondition":          "keyspace pk unique cond",
		"TxnOp":                 "put add_keys remove_keys delete increment set_ttl",
		"GetRequest":            "keyspace pk",
		"GetManyRequest":        "keyspace pks",
		"BatchRequest":          "ops",
		"DeleteRangeRequest":    "keyspace start end",
		"GetByRequest":          "keyspace index key",
		"ScanRequest":           "keyspace index start end reverse limit cursor",
		"ChangesRequest":        "keyspace start end beginning now timestamp cursor limit upto",
		"ChangeEvent":           "pk ts record cursor",
		"ChangesResponse":       "changes watermark cursor resolved",
		"ReadMode":              "session bounded_ms as_of",
		"Request": "timeout_ms origin read id no_forward trace want_spans create_keyspace create_index put add_keys " +
			"remove_keys delete get get_by scan txn register_session increment topology changes nodes " +
			"get_many batch delete_range set_ttl cross",
		"TopologyRequest":        "keyspaces",
		"TopologyResponse":       "ranges leaders placements max_request_bytes leads holders",
		"Holders":                "slots",
		"Placement":              "keyspace range",
		"NodesRequest":           "action slots zone replication_factor",
		"NodesResponse":          "nodes replication_factor",
		"Node":                   "slot addr zone removed member live replicas",
		"Origin":                 "session seq",
		"RegisterSessionRequest": "session range",
		"Record":                 "pk value version keys expires_at_ms",
		"WriteResult":            "version deleted existed incremented value",
		"TxnFailure":             "is_condition index error",
		"TxnResponse":            "committed results failed",
		"GetResponse":            "record",
		"GetManyResponse":        "records",
		"BatchResponse":          "results",
		"DeleteRangeResponse":    "deleted next",
		"ScanItem":               "key record",
		"ScanResponse":           "items cursor",
		"Error":                  "code message current_version value retry_after_ms",
		"Response": "ts id error ok write get scan txn topology cross changes nodes get_many " +
			"batch delete_range timing",
		"Timing": "total_us pacing_us queue_us commit_us apply_us read_us lease_us lock_us " +
			"resolve_us install_us network_us node spans left_out", // Between nodes only.
		"Span":  "name start_us took_us range sent_to node within",
		"Tuple": "components", "UniqueKey": "index key", "Frame": "request response", "Empty": "",
	}
	msgs := pb.File_zeta_v1_zeta_proto.Messages()
	for i := range msgs.Len() {
		m := msgs.Get(i)
		name := string(m.Name())
		if strings.HasPrefix(name, "Cross") {
			continue // Between nodes only.
		}
		want, ok := known[name]
		if !ok {
			t.Errorf("message %s is new: handle it, then list it here", name)
			continue
		}
		fields := map[string]bool{}
		for _, f := range strings.Fields(want) {
			fields[f] = true
		}
		for j := range m.Fields().Len() {
			if f := string(m.Fields().Get(j).Name()); !fields[f] {
				t.Errorf("%s.%s is new: handle it, then list it here", name, f)
			}
		}
	}
}
