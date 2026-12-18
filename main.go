// kt-go: a Kafka CLI tool inspired by fgeller/kt, built on franz-go.
// Full Kafka support including 4.x — franz-go performs proper ApiVersions
// negotiation, so produce/consume/admin work on brokers from 0.8 through 4.x.
//
// Commands:
//   produce  - read stdin (line-oriented) and produce to a topic
//   consume  - consume a topic by partition/offset range, or via consumer group
//   topic    - list/describe topics, partitions, leaders, first/last offsets
//   group    - list consumer groups, show lag, reset group offsets
//   admin    - create/delete topics
//
// Env: KT_BROKERS (default brokers), KT_TOPIC (default topic).
package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

const usage = `kt-go - a Kafka tool that works with Kafka 0.8 ~ 4.x (franz-go based)

Usage: kt-go <command> [flags]
       kt-go help <command>          per-command flags & examples

Commands:
  produce   produce messages from stdin (JSON / -literal / -K modes)
  consume   consume messages (offset intervals or consumer group)
  topic     list topics, partitions, leaders, first/last offsets
  group     consumer groups: list | lag | offsets | reset
  admin     create / delete topics
  version   show tool version

Global flags (all commands):
  -b <brokers>        seed brokers, comma separated (env KT_BROKERS, default localhost:9092)
  -t <topic>          topic (env KT_TOPIC) — where applicable
  -tls-skip-verify    skip TLS certificate verification (self-signed envs)

Examples:
  echo 'hello' | kt-go produce -t test -literal
  echo '{"key":"k1","value":"v1"}' | kt-go produce -t test
  kt-go consume -t test -offsets all=oldest:newest
  kt-go consume -t test -latest
  kt-go consume -t test -group myapp
  kt-go topic -filter test -partitions -offsets
  kt-go group lag -g myapp
  kt-go group reset -g myapp -t test -to newest
  kt-go admin -create -t demo -partitions 3 -replication-factor 1
`

const usageProduce = `produce - produce messages from stdin to a topic

One message per line. Input modes:
  default     line is JSON: {"key":"k1","value":"v1","partition":0,"headers":{"h1":"v1"}}
              non-JSON lines fall back to value-only (kt behavior)
  -literal    line is the value as-is, key=null
  -K <sep>    line is key<sep>value; lines without the separator are value-only

Flags:
  -b <brokers>        seed brokers, comma separated (env KT_BROKERS, default localhost:9092)
  -t <topic>          target topic (env KT_TOPIC, required)
  -literal            raw-line input mode
  -k <key>            fixed key for every message
  -K <sep>            key:value separator mode (e.g. -K :)
  -H <k=v>            message header, repeatable
  -partition <n>      produce to a specific partition (-1 = automatic)
  -decodekey <enc>    decode key bytes: string | hex | base64 (default string)
  -decodevalue <enc>  decode value bytes: string | hex | base64 (default string)
  -pretty             pretty-print the per-message result JSON
  -tls-skip-verify    skip TLS certificate verification

Examples:
  echo 'this is test' | kt-go produce -t test -literal
  echo '{"key":"k1","value":"v1","headers":{"src":"cli"}}' | kt-go produce -t test
  echo 'id-1:hello' | kt-go produce -t test -K :
  echo 'pinned' | kt-go produce -t test -partition 1 -H src=cli
  kt-go produce -t test -k fixed <<'EOF'
line1
line2
EOF
`

const usageConsume = `consume - read messages from a topic

Modes:
  manual  (default)   read partitions by offset interval; exits when the
                      requested range is drained, or keeps following when
                      the end bound is empty (tail behavior)
  group   (-group g)  join a consumer group; auto-commits unless -no-commit

-offsets syntax (manual mode), comma separated: partition=start:end
  partition    partition number, or "all" for every partition
  start/end    absolute offset, or oldest | newest | oldest+N | newest-N
  empty start  oldest (newest when -latest is set)
  empty end    keep following; stop with -n, Ctrl-C, or a set end

Flags:
  -b <brokers>        seed brokers, comma separated (env KT_BROKERS, default localhost:9092)
  -t <topic>          topic to consume (env KT_TOPIC, required)
  -group <g>          consumer group mode (manual start offsets are ignored)
  -offsets <spec>     partition intervals, e.g. "all=oldest:newest" or "0=100:200,1=newest-5:"
  -latest             manual mode: start from the newest offset (tail -f)
  -n <N>              exit after N records (0 = unlimited)
  -no-commit          group mode: do not commit offsets
  -encodekey <enc>    print key as: string | hex | base64 (default string)
  -encodevalue <enc>  print value as: string | hex | base64 (default string)
  -pretty             pretty-print output JSON
  -tls-skip-verify    skip TLS certificate verification

Examples:
  kt-go consume -t test                          # all partitions, oldest -> end, exit
  kt-go consume -t test -latest                  # tail: wait for new messages
  kt-go consume -t test -offsets all=oldest:newest
  kt-go consume -t test -offsets 0=100:200       # partition 0, offsets 100..200
  kt-go consume -t test -offsets 1=newest-5:     # partition 1, last 5 then follow
  kt-go consume -t test -offsets 0=oldest+3:oldest+10
  kt-go consume -t test -group myapp             # group mode with auto-commit
  kt-go consume -t test -n 10                    # stop after 10 records
`

const usageTopic = `topic - list and describe topics

Flags:
  -b <brokers>       seed brokers, comma separated (env KT_BROKERS, default localhost:9092)
  -filter <regex>    regex filter on topic name
  -partitions        include per-partition detail (id/leader/replicas/isr)
  -offsets           include first/last offset per partition (with -partitions)
  -pretty            pretty-print output JSON (default true)
  -tls-skip-verify   skip TLS certificate verification

Examples:
  kt-go topic                                     # list all topics
  kt-go topic -filter "^test"                     # regex filter
  kt-go topic -filter test -partitions -offsets   # full partition detail
`

const usageGroup = `group - manage consumer groups

Usage: kt-go group <subcommand> [flags]

Subcommands:
  list      list all consumer groups (id, state, protocol type)
  lag       committed vs end offset per partition + total lag
  offsets   show committed offsets
  reset     reset committed offsets for one topic

Flags (apply to subcommands where relevant):
  -b <brokers>       seed brokers, comma separated (env KT_BROKERS, default localhost:9092)
  -g <group>         consumer group (lag / offsets / reset)
  -t <topic>         topic (reset only)
  -to <pos>          reset target: oldest | newest | absolute offset (reset only)
  -tls-skip-verify   skip TLS certificate verification

Examples:
  kt-go group list
  kt-go group lag -g myapp
  kt-go group offsets -g myapp
  kt-go group reset -g myapp -t test -to oldest
  kt-go group reset -g myapp -t test -to newest
  kt-go group reset -g myapp -t test -to 12345

Note: reset only affects partitions the group has already committed offsets
for. A group that never consumed the topic must consume once first.
`

const usageAdmin = `admin - create / delete topics

Flags:
  -b <brokers>              seed brokers, comma separated (env KT_BROKERS, default localhost:9092)
  -t <topic>                topic to create/delete (env KT_TOPIC)
  -create                   create the topic
  -delete                   delete the topic
  -partitions <n>           partitions when creating (default 1)
  -replication-factor <n>   replication factor when creating (default 1)
  -tls-skip-verify          skip TLS certificate verification

Examples:
  kt-go admin -create -t demo -partitions 3 -replication-factor 1
  kt-go admin -delete -t demo
`

var cmdHelp = map[string]string{
	"produce": usageProduce,
	"consume": usageConsume,
	"topic":   usageTopic,
	"group":   usageGroup,
	"admin":   usageAdmin,
}

func main() {
	if len(os.Args) < 2 {
		fmt.Print(usage)
		os.Exit(1)
	}
	rest := os.Args[2:]
	switch os.Args[1] {
	case "produce":
		cmdProduce(rest)
	case "consume":
		cmdConsume(rest)
	case "topic":
		cmdTopic(rest)
	case "group":
		cmdGroup(rest)
	case "admin":
		cmdAdmin(rest)
	case "version":
		fmt.Println("kt-go 1.0.1 (franz-go; Kafka 0.8.0 - 4.x via ApiVersions negotiation)")
	case "help", "-h", "-help", "--help":
		if len(rest) > 0 {
			if h, ok := cmdHelp[rest[0]]; ok {
				fmt.Print(h)
			} else {
				fmt.Printf("unknown command %q\n\n%s\n", rest[0], usage)
				os.Exit(1)
			}
		} else {
			fmt.Print(usage)
		}
	default:
		fmt.Printf("unknown command %q\n\n%s\n", os.Args[1], usage)
		os.Exit(1)
	}
}

// ---------------------------------------------------------------- helpers

type headerList []string

func (h *headerList) String() string { return strings.Join(*h, ", ") }
func (h *headerList) Set(v string) error {
	if v == "" {
		return nil
	}
	*h = append(*h, v)
	return nil
}

func failf(format string, a ...any) {
	fmt.Fprintf(os.Stderr, "[error] "+format+"\n", a...)
	os.Exit(1)
}

func warnf(format string, a ...any) {
	fmt.Fprintf(os.Stderr, "[warn] "+format+"\n", a...)
}

// decodeInput converts raw text to bytes honoring string|hex|base64.
func decodeInput(s, enc, what string) []byte {
	switch enc {
	case "hex":
		b, err := hex.DecodeString(s)
		if err != nil {
			failf("failed to decode %s as hex: %v", what, err)
		}
		return b
	case "base64":
		b, err := base64.StdEncoding.DecodeString(s)
		if err != nil {
			failf("failed to decode %s as base64: %v", what, err)
		}
		return b
	default:
		return []byte(s)
	}
}

// encodeBytes converts raw bytes to text honoring string|hex|base64.
func encodeBytes(b []byte, enc string) *string {
	if b == nil {
		return nil
	}
	var s string
	switch enc {
	case "hex":
		s = hex.EncodeToString(b)
	case "base64":
		s = base64.StdEncoding.EncodeToString(b)
	default:
		s = string(b)
	}
	return &s
}

func newFlags(name string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.Usage = func() {
		// "group list" and friends map to the "group" help page
		key, _, _ := strings.Cut(name, " ")
		if h, ok := cmdHelp[key]; ok {
			fmt.Fprint(os.Stderr, h)
		} else {
			fmt.Fprint(os.Stderr, usage)
		}
	}
	return fs
}

func brokersArg(fs *flag.FlagSet) *string {
	return fs.String("b", envOr("KT_BROKERS", "localhost:9092"),
		"comma separated seed brokers (env KT_BROKERS)")
}

func topicArg(fs *flag.FlagSet) *string {
	return fs.String("t", os.Getenv("KT_TOPIC"), "topic (env KT_TOPIC)")
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func clientOpts(brokers string, skipTLS bool) []kgo.Opt {
	opts := []kgo.Opt{
		kgo.SeedBrokers(strings.Split(brokers, ",")...),
		kgo.ClientID("kt-go"),
	}
	if skipTLS {
		opts = append(opts, kgo.DialTLSConfig(&tls.Config{InsecureSkipVerify: true}))
	}
	return opts
}

func newClient(brokers string, skipTLS bool, extra ...kgo.Opt) *kgo.Client {
	opts := append(clientOpts(brokers, skipTLS), extra...)
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		failf("failed to create kafka client: %v", err)
	}
	return cl
}

// mustTopic resolves -t or exits.
func mustTopic(t string) string {
	if t == "" {
		failf("topic is required (-t or env KT_TOPIC)")
	}
	return t
}

func ctxSignal() context.Context {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	_ = cancel // process exits anyway
	return ctx
}

// ---------------------------------------------------------------- produce

type produceMsg struct {
	Key       *string           `json:"key"`
	Value     *string           `json:"value"`
	Partition *int32            `json:"partition"`
	Headers   map[string]string `json:"headers"`
}

func cmdProduce(args []string) {
	fs := newFlags("produce")
	brokers := brokersArg(fs)
	topic := topicArg(fs)
	literal := fs.Bool("literal", false, "treat each stdin line literally as the value (key=null)")
	fixedKey := fs.String("k", "", "fixed key for every message")
	keySep := fs.String("K", "", "split each line by this separator: left=key right=value")
	decodeKey := fs.String("decodekey", "string", "decode input key as (string|hex|base64)")
	decodeValue := fs.String("decodevalue", "string", "decode input value as (string|hex|base64)")
	var headers headerList
	fs.Var(&headers, "H", "message header k=v (repeatable)")
	part := fs.Int("partition", -1, "partition to produce to (-1 = automatic)")
	pretty := fs.Bool("pretty", false, "pretty print output JSON")
	skipTLS := fs.Bool("tls-skip-verify", false, "skip TLS certificate verification")
	if err := fs.Parse(args); err != nil {
		os.Exit(2)
	}
	t := mustTopic(*topic)

	var fixedKeyBytes []byte
	if *fixedKey != "" {
		fixedKeyBytes = decodeInput(*fixedKey, *decodeKey, "key")
	}

	buildRecord := func(line string) *kgo.Record {
		rec := &kgo.Record{Topic: t}
		// header flag values first
		for _, h := range headers {
			k, v, _ := strings.Cut(h, "=")
			rec.Headers = append(rec.Headers, kgo.RecordHeader{Key: k, Value: []byte(v)})
		}
		switch {
		case *literal:
			rec.Value = decodeInput(line, *decodeValue, "value")
			rec.Key = fixedKeyBytes
		case *keySep != "":
			k, v, found := strings.Cut(line, *keySep)
			if !found { // no separator: whole line is the value
				rec.Value = decodeInput(line, *decodeValue, "value")
			} else {
				rec.Key = decodeInput(k, *decodeKey, "key")
				rec.Value = decodeInput(v, *decodeValue, "value")
			}
			if fixedKeyBytes != nil {
				rec.Key = fixedKeyBytes
			}
		default:
			var m produceMsg
			if err := json.Unmarshal([]byte(line), &m); err != nil {
				// not JSON: fall back to value-only, like kt
				rec.Value = decodeInput(line, *decodeValue, "value")
			} else {
				if m.Key != nil {
					rec.Key = decodeInput(*m.Key, *decodeKey, "key")
				}
				if m.Value != nil {
					rec.Value = decodeInput(*m.Value, *decodeValue, "value")
				}
				if m.Partition != nil && *m.Partition >= 0 {
					rec.Partition = *m.Partition
				}
				for hk, hv := range m.Headers {
					rec.Headers = append(rec.Headers, kgo.RecordHeader{Key: hk, Value: []byte(hv)})
				}
			}
			if fixedKeyBytes != nil {
				rec.Key = fixedKeyBytes
			}
		}
		if *part >= 0 {
			rec.Partition = int32(*part)
		}
		return rec
	}

	printResult := func(r *kgo.Record) {
		out := map[string]any{"count": 1, "partition": r.Partition, "startOffset": r.Offset}
		var b []byte
		if *pretty {
			b, _ = json.MarshalIndent(out, "", "  ")
		} else {
			b, _ = json.Marshal(out)
		}
		fmt.Println(string(b))
	}

	cl := newClient(*brokers, *skipTLS)
	defer cl.Close()
	ctx := ctxSignal()

	// Interactive (TTY) input: produce one-by-one for immediate feedback.
	// Piped/file input: collect everything and let franz-go batch efficiently.
	fi, _ := os.Stdin.Stat()
	interactive := (fi.Mode() & os.ModeCharDevice) != 0

	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 1024*1024), 64*1024*1024)

	var batch []*kgo.Record
	flush := func() {
		if len(batch) == 0 {
			return
		}
		res := cl.ProduceSync(ctx, batch...)
		for _, pr := range res {
			if pr.Err != nil {
				failf("failed to produce: %v", pr.Err)
			}
			printResult(pr.Record)
		}
		batch = batch[:0]
	}

	for sc.Scan() {
		line := sc.Text()
		if line == "" {
			continue
		}
		rec := buildRecord(line)
		if interactive {
			res := cl.ProduceSync(ctx, rec)
			if res[0].Err != nil {
				failf("failed to produce: %v", res[0].Err)
			}
			printResult(rec)
		} else {
			batch = append(batch, rec)
			if len(batch) >= 2000 {
				flush()
			}
		}
	}
	flush()
}

// ---------------------------------------------------------------- consume

type interval struct {
	start, end string // raw expressions
}

// offsetExpr resolves oldest|newest|N|oldest+N|newest-N to an absolute offset.
// ListedOffsets.Lookup returns (Offset, bool), so missing entries become errors here.
func offsetExpr(starts, ends kadm.ListedOffsets, topic string, part int32, expr string) (int64, error) {
	expr = strings.TrimSpace(expr)
	switch {
	case expr == "oldest" || expr == "":
		so, ok := starts.Lookup(topic, part)
		if !ok {
			return 0, fmt.Errorf("no start offset for %s-%d", topic, part)
		}
		return so.Offset, nil
	case expr == "newest":
		eo, ok := ends.Lookup(topic, part)
		if !ok {
			return 0, fmt.Errorf("no end offset for %s-%d", topic, part)
		}
		return eo.Offset - 1, nil
	case strings.HasPrefix(expr, "oldest+"):
		base, err := lookupOne(starts, topic, part, "start")
		if err != nil {
			return 0, err
		}
		rel, err := strconv.ParseInt(strings.TrimPrefix(expr, "oldest+"), 10, 64)
		if err != nil {
			return 0, fmt.Errorf("bad offset expression %q", expr)
		}
		return base + rel, nil
	case strings.HasPrefix(expr, "newest-"):
		base, err := lookupOne(ends, topic, part, "end")
		if err != nil {
			return 0, err
		}
		rel, err := strconv.ParseInt(strings.TrimPrefix(expr, "newest-"), 10, 64)
		if err != nil {
			return 0, fmt.Errorf("bad offset expression %q", expr)
		}
		return base - rel, nil
	}
	v, err := strconv.ParseInt(expr, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("bad offset expression %q", expr)
	}
	return v, nil
}

// lookupOne extracts an absolute offset from a ListedOffsets result.
// ListedOffset.Offset is the record offset (or -1 if not found).
func lookupOne(list kadm.ListedOffsets, topic string, part int32, what string) (int64, error) {
	o, ok := list.Lookup(topic, part)
	if !ok || o.Offset < 0 {
		return 0, fmt.Errorf("no %s offset for %s-%d", what, topic, part)
	}
	return o.Offset, nil
}

type jrec struct {
	Topic     string            `json:"topic"`
	Partition int32             `json:"partition"`
	Offset    int64             `json:"offset"`
	Key       *string           `json:"key"`
	Value     *string           `json:"value"`
	Headers   map[string]string `json:"headers,omitempty"`
	Timestamp string            `json:"timestamp,omitempty"`
}

func cmdConsume(args []string) {
	fs := newFlags("consume")
	brokers := brokersArg(fs)
	topic := topicArg(fs)
	group := fs.String("group", "", "consumer group to join (mutually exclusive with -offsets)")
	offsets := fs.String("offsets", "", `partition=interval list, e.g. "all=oldest:newest", "0=100:200,1=newest-5:"`)
	latest := fs.Bool("latest", false, "start from the newest offset (manual mode only)")
	encodeKey := fs.String("encodekey", "string", "present key as (string|hex|base64)")
	encodeValue := fs.String("encodevalue", "string", "present value as (string|hex|base64)")
	maxRecs := fs.Int64("n", 0, "exit after N records (0 = unlimited)")
	noCommit := fs.Bool("no-commit", false, "do not commit offsets when using -group")
	pretty := fs.Bool("pretty", false, "pretty print output JSON")
	skipTLS := fs.Bool("tls-skip-verify", false, "skip TLS certificate verification")
	if err := fs.Parse(args); err != nil {
		os.Exit(2)
	}
	t := mustTopic(*topic)
	if *group != "" && *offsets != "" {
		warnf("group mode: only the END bound of -offsets 'all=start:end' is honored")
	}

	// parse -offsets into per-partition intervals
	intervals := map[int32]*interval{}
	if *offsets != "" {
		for _, item := range strings.Split(*offsets, ",") {
			pp, iv, ok := strings.Cut(strings.TrimSpace(item), "=")
			if !ok {
				failf("bad -offsets item %q, want partition=start:end", item)
			}
			s, e, _ := strings.Cut(iv, ":")
			if pp == "all" {
				pp = "-1"
			}
			p, err := strconv.ParseInt(pp, 10, 32)
			if err != nil {
				failf("bad partition %q", pp)
			}
			intervals[int32(p)] = &interval{start: s, end: e}
		}
	}

	// Bootstrap client: resolve start/end expressions to absolute numbers.
	boot := newClient(*brokers, *skipTLS)
	adm := kadm.NewClient(boot)
	bctx := ctxSignal()

	startAbs := map[int32]int64{}   // manual mode: absolute start per partition
	stopAt := map[int32]int64{}     // absolute stop (inclusive) per partition
	haveStop := map[int32]bool{}

	if *group == "" {
		// resolve explicit intervals; fetch both bounds (expressions may mix oldest/newest)
		starts, err := adm.ListStartOffsets(bctx, t)
		if err != nil {
			failf("failed to list start offsets: %v", err)
		}
		ends, err := adm.ListEndOffsets(bctx, t)
		if err != nil {
			failf("failed to list end offsets: %v", err)
		}
		for p, iv := range intervals {
			if iv.start != "" {
				v, err := offsetExpr(starts, ends, t, p, iv.start)
				if err != nil {
					failf("resolve start for partition %d: %v", p, err)
				}
				startAbs[p] = v
			}
			if iv.end != "" {
				v, err := offsetExpr(starts, ends, t, p, iv.end)
				if err != nil {
					failf("resolve end for partition %d: %v", p, err)
				}
				stopAt[p] = v
				haveStop[p] = true
			}
		}
	} else if len(intervals) > 0 {
		// group mode: only stop positions are honored
		if iv, ok := intervals[-1]; ok && iv.end != "" {
			ends, err := adm.ListEndOffsets(bctx, t)
			if err != nil {
				failf("failed to list end offsets: %v", err)
			}
			ends.Each(func(o kadm.ListedOffset) {
				v, err := offsetExpr(kadm.ListedOffsets{}, ends, t, o.Partition, iv.end)
				if err == nil {
					stopAt[o.Partition] = v
					haveStop[o.Partition] = true
				}
			})
		}
	}
	boot.Close()

	var cl *kgo.Client
	if *group != "" {
		opts := []kgo.Opt{
			kgo.ConsumerGroup(*group),
			kgo.ConsumeTopics(t),
			kgo.ConsumeResetOffset(kgo.NewOffset().AtCommitted()),
		}
		if *noCommit {
			opts = append(opts, kgo.DisableAutoCommit())
		}
		cl = newClient(*brokers, *skipTLS, opts...)
	} else {
		// manual assignment: need explicit partitions. Without -offsets,
		// consume all partitions from the oldest offset (kt semantics).
		// NOTE: inner map must be initialized before writing entries.
		partMap := map[string]map[int32]kgo.Offset{t: {}}
		if len(intervals) == 0 || hasAll(intervals) {
			b2 := newClient(*brokers, *skipTLS)
			a2 := kadm.NewClient(b2)
			ends, err := a2.ListEndOffsets(bctx, t)
			if err != nil {
				failf("failed to list partitions of %s: %v", t, err)
			}
			starts, err := a2.ListStartOffsets(bctx, t)
			if err != nil {
				failf("failed to list start offsets: %v", err)
			}
			def := intervals[-1]
			ends.Each(func(o kadm.ListedOffset) {
				start := kgo.NewOffset().AtStart()
				if def != nil && def.start != "" {
					v, err := offsetExpr(starts, ends, t, o.Partition, def.start)
					if err != nil {
						failf("resolve start for partition %d: %v", o.Partition, err)
					}
					start = kgo.NewOffset().At(v)
				} else if *latest {
					start = kgo.NewOffset().AtEnd()
				}
				partMap[t][o.Partition] = start
			})
			b2.Close()
			delete(intervals, -1) // defaults already applied
			// merge explicitly listed partitions
			for p, iv := range intervals {
				if iv.start != "" {
					partMap[t][p] = kgo.NewOffset().At(startAbs[p])
				}
			}
		} else {
			// explicit partitions only: resolve any empty start via defaults
			b2 := newClient(*brokers, *skipTLS)
			a2 := kadm.NewClient(b2)
			starts, err := a2.ListStartOffsets(bctx, t)
			if err != nil {
				failf("failed to list start offsets: %v", err)
			}
			b2.Close()
			for p := range intervals {
				if v, ok := startAbs[p]; ok {
					partMap[t][p] = kgo.NewOffset().At(v)
					continue
				}
				if def := intervals[p]; def != nil && def.start != "" {
					v, err := offsetExpr(starts, kadm.ListedOffsets{}, t, p, def.start)
					if err != nil {
						failf("resolve start for partition %d: %v", p, err)
					}
					partMap[t][p] = kgo.NewOffset().At(v)
					continue
				}
				if *latest {
					partMap[t][p] = kgo.NewOffset().AtEnd()
				} else {
					partMap[t][p] = kgo.NewOffset().AtStart()
				}
			}
		}
		cl = newClient(*brokers, *skipTLS, kgo.ConsumePartitions(partMap))
	}
	defer cl.Close()

	ctx := ctxSignal()
	printed := int64(0)
	doneParts := map[int32]bool{}

	finished := func() bool {
		for p := range haveStop {
			if !doneParts[p] {
				return false
			}
		}
		return len(haveStop) > 0
	}

	for {
		if finished() {
			return
		}
		fs2 := cl.PollRecords(ctx, 500)
		fs2.EachError(func(topic string, p int32, err error) {
			warnf("fetch error %s-%d: %v", topic, p, err)
		})
		n := fs2.NumRecords()
		if n == 0 {
			if ctx.Err() != nil {
				return
			}
			continue
		}
		var toCommit []*kgo.Record
		stopPending := false
		for _, r := range fs2.Records() {
			out := jrec{
				Topic:     r.Topic,
				Partition: r.Partition,
				Offset:    r.Offset,
				Key:       encodeBytes(r.Key, *encodeKey),
				Value:     encodeBytes(r.Value, *encodeValue),
				Timestamp: r.Timestamp.Format(time.RFC3339Nano),
			}
			if len(r.Headers) > 0 {
				out.Headers = map[string]string{}
				for _, h := range r.Headers {
					out.Headers[h.Key] = string(h.Value)
				}
			}
			var b []byte
			if *pretty {
				b, _ = json.MarshalIndent(out, "", "  ")
			} else {
				b, _ = json.Marshal(out)
			}
			fmt.Println(string(b))
			printed++
			toCommit = append(toCommit, r)
			if *maxRecs > 0 && printed >= *maxRecs {
				if *group != "" && !*noCommit {
					_ = cl.CommitRecords(ctx, toCommit...)
				}
				return
			}
			if haveStop[r.Partition] && r.Offset >= stopAt[r.Partition] {
				doneParts[r.Partition] = true
				stopPending = true
			}
		}
		if *group != "" && !*noCommit {
			_ = cl.CommitRecords(ctx, toCommit...)
		}
		if stopPending && finished() {
			return
		}
		if finished() {
			return
		}
		if ctx.Err() != nil {
			return
		}
	}
}

func hasAll(m map[int32]*interval) bool {
	_, ok := m[-1]
	return ok
}

// ---------------------------------------------------------------- topic

func cmdTopic(args []string) {
	fs := newFlags("topic")
	brokers := brokersArg(fs)
	filter := fs.String("filter", "", "regex filter on topic name")
	withParts := fs.Bool("partitions", false, "include per-partition detail")
	withOffsets := fs.Bool("offsets", false, "include first/last offset per partition")
	pretty := fs.Bool("pretty", true, "pretty print output JSON")
	skipTLS := fs.Bool("tls-skip-verify", false, "skip TLS certificate verification")
	if err := fs.Parse(args); err != nil {
		os.Exit(2)
	}

	ctx := ctxSignal()
	cl := newClient(*brokers, *skipTLS)
	defer cl.Close()
	adm := kadm.NewClient(cl)

	td, err := adm.ListTopics(ctx) // no topics = all topics
	if err != nil {
		failf("failed to list topics: %v", err)
	}

	var re *regexp.Regexp
	if *filter != "" {
		re, err = regexp.Compile(*filter)
		if err != nil {
			failf("bad -filter regex: %v", err)
		}
	}

	names := make([]string, 0, len(td))
	for name := range td {
		if re == nil || re.MatchString(name) {
			names = append(names, name)
		}
	}
	sort.Strings(names)

	var starts, ends kadm.ListedOffsets
	if *withOffsets && len(names) > 0 {
		starts, err = adm.ListStartOffsets(ctx, names...)
		if err != nil {
			warnf("list start offsets: %v", err)
		}
		ends, err = adm.ListEndOffsets(ctx, names...)
		if err != nil {
			warnf("list end offsets: %v", err)
		}
	}

	type pinfo struct {
		ID       int32   `json:"id"`
		Leader   int32   `json:"leader"`
		Replicas []int32 `json:"replicas"`
		ISR      []int32 `json:"isr"`
		First    *int64  `json:"first,omitempty"`
		Last     *int64  `json:"last,omitempty"`
	}
	topicsOut := make([]map[string]any, 0, len(names))
	for _, name := range names {
		detail := td[name]
		if detail.Err != nil {
			topicsOut = append(topicsOut, map[string]any{"name": name, "error": detail.Err.Error()})
			continue
		}
		entry := map[string]any{"name": name}
		if *withParts {
			parts := make([]pinfo, 0, len(detail.Partitions))
			for _, p := range detail.Partitions {
				pi := pinfo{ID: p.Partition, Leader: p.Leader, Replicas: p.Replicas, ISR: p.ISR}
				if *withOffsets {
					if o, ok := starts.Lookup(name, p.Partition); ok {
						v := o.Offset
						pi.First = &v
					}
					if o, ok := ends.Lookup(name, p.Partition); ok {
						v := o.Offset
						pi.Last = &v
					}
				}
				parts = append(parts, pi)
			}
			sort.Slice(parts, func(i, j int) bool { return parts[i].ID < parts[j].ID })
			entry["partitions"] = parts
		} else {
			entry["partitions"] = len(detail.Partitions)
		}
		topicsOut = append(topicsOut, entry)
	}

	var b []byte
	if *pretty {
		b, _ = json.MarshalIndent(topicsOut, "", "  ")
	} else {
		b, _ = json.Marshal(topicsOut)
	}
	fmt.Println(string(b))
}

// ---------------------------------------------------------------- group

func cmdGroup(args []string) {
	if len(args) == 0 {
		fmt.Print(usageGroup)
		os.Exit(1)
	}
	sub, rest := args[0], args[1:]
	switch sub {
	case "list":
		groupList(rest)
	case "lag":
		groupLag(rest)
	case "offsets":
		groupOffsets(rest)
	case "reset":
		groupReset(rest)
	default:
		failf("unknown group subcommand %q", sub)
	}
}

func groupList(args []string) {
	fs := newFlags("group list")
	brokers := brokersArg(fs)
	skipTLS := fs.Bool("tls-skip-verify", false, "skip TLS certificate verification")
	if err := fs.Parse(args); err != nil {
		os.Exit(2)
	}
	ctx := ctxSignal()
	cl := newClient(*brokers, *skipTLS)
	defer cl.Close()
	adm := kadm.NewClient(cl)

	lg, err := adm.ListGroups(ctx)
	if err != nil {
		failf("failed to list groups: %v", err)
	}
	type ginfo struct {
		Group string `json:"group"`
		State string `json:"state"`
		Proto string `json:"protocol_type"`
	}
	out := make([]ginfo, 0, len(lg))
	for _, g := range lg {
		out = append(out, ginfo{Group: g.Group, State: g.State, Proto: g.ProtocolType})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Group < out[j].Group })
	b, _ := json.MarshalIndent(out, "", "  ")
	fmt.Println(string(b))
}

func groupLag(args []string) {
	fs := newFlags("group lag")
	brokers := brokersArg(fs)
	g := fs.String("g", "", "consumer group (required)")
	skipTLS := fs.Bool("tls-skip-verify", false, "skip TLS certificate verification")
	if err := fs.Parse(args); err != nil {
		os.Exit(2)
	}
	if *g == "" {
		failf("-g is required")
	}
	ctx := ctxSignal()
	cl := newClient(*brokers, *skipTLS)
	defer cl.Close()
	adm := kadm.NewClient(cl)

	committed, err := adm.FetchOffsets(ctx, *g)
	if err != nil {
		failf("failed to fetch offsets for group %s: %v", *g, err)
	}
	// collect topics the group consumes
	tset := map[string]bool{}
	committed.Each(func(o kadm.OffsetResponse) { tset[o.Topic] = true })
	topics := make([]string, 0, len(tset))
	for tn := range tset {
		topics = append(topics, tn)
	}
	ends, err := adm.ListEndOffsets(ctx, topics...)
	if err != nil {
		failf("failed to list end offsets: %v", err)
	}

	type row struct {
		Topic     string `json:"topic"`
		Partition int32  `json:"partition"`
		Committed int64  `json:"committed"`
		End       int64  `json:"end"`
		Lag       int64  `json:"lag"`
	}
	var rows []row
	var total int64
	committed.Each(func(o kadm.OffsetResponse) {
		if o.Err != nil {
			return
		}
		_e, ok := ends.Lookup(o.Topic, o.Partition)
		if !ok {
			return
		}
		lag := _e.Offset - o.At
		rows = append(rows, row{o.Topic, o.Partition, o.At, _e.Offset, lag})
		total += lag
	})
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Topic != rows[j].Topic {
			return rows[i].Topic < rows[j].Topic
		}
		return rows[i].Partition < rows[j].Partition
	})
	out := map[string]any{"group": *g, "total_lag": total, "partitions": rows}
	b, _ := json.MarshalIndent(out, "", "  ")
	fmt.Println(string(b))
}

func groupOffsets(args []string) {
	fs := newFlags("group offsets")
	brokers := brokersArg(fs)
	g := fs.String("g", "", "consumer group (required)")
	skipTLS := fs.Bool("tls-skip-verify", false, "skip TLS certificate verification")
	if err := fs.Parse(args); err != nil {
		os.Exit(2)
	}
	if *g == "" {
		failf("-g is required")
	}
	ctx := ctxSignal()
	cl := newClient(*brokers, *skipTLS)
	defer cl.Close()
	adm := kadm.NewClient(cl)

	committed, err := adm.FetchOffsets(ctx, *g)
	if err != nil {
		failf("failed to fetch offsets: %v", err)
	}
	type row struct {
		Topic     string `json:"topic"`
		Partition int32  `json:"partition"`
		Offset    int64  `json:"offset"`
	}
	var rows []row
	committed.Each(func(o kadm.OffsetResponse) {
		if o.Err != nil {
			return
		}
		rows = append(rows, row{o.Topic, o.Partition, o.At})
	})
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Topic != rows[j].Topic {
			return rows[i].Topic < rows[j].Topic
		}
		return rows[i].Partition < rows[j].Partition
	})
	b, _ := json.MarshalIndent(rows, "", "  ")
	fmt.Println(string(b))
}

func groupReset(args []string) {
	fs := newFlags("group reset")
	brokers := brokersArg(fs)
	g := fs.String("g", "", "consumer group (required)")
	topic := topicArg(fs)
	to := fs.String("to", "", "oldest | newest | absolute offset number")
	skipTLS := fs.Bool("tls-skip-verify", false, "skip TLS certificate verification")
	if err := fs.Parse(args); err != nil {
		os.Exit(2)
	}
	t := mustTopic(*topic)
	if *g == "" || *to == "" {
		failf("-g and -to are required (-to oldest|newest|N)")
	}
	ctx := ctxSignal()
	cl := newClient(*brokers, *skipTLS)
	defer cl.Close()
	adm := kadm.NewClient(cl)

	committed, err := adm.FetchOffsets(ctx, *g)
	if err != nil {
		failf("failed to fetch offsets: %v", err)
	}
	var ends, starts kadm.ListedOffsets
	if *to == "newest" {
		ends, err = adm.ListEndOffsets(ctx, t)
		if err != nil {
			failf("failed to list end offsets: %v", err)
		}
	} else if *to == "oldest" {
		starts, err = adm.ListStartOffsets(ctx, t)
		if err != nil {
			failf("failed to list start offsets: %v", err)
		}
	} else if _, err = strconv.ParseInt(*to, 10, 64); err != nil {
		failf("bad -to value %q", *to)
	}

	offsets := kadm.Offsets{}
	committed.Each(func(o kadm.OffsetResponse) {
		if o.Err != nil || o.Topic != t {
			return
		}
		no := o.Offset // keep topic/partition/leader epoch
		switch {
		case *to == "oldest":
			if so, ok := starts.Lookup(t, o.Partition); ok {
				no.At = so.Offset
			}
		case *to == "newest":
			if eo, ok := ends.Lookup(t, o.Partition); ok {
				no.At = eo.Offset
			}
		default:
			v, _ := strconv.ParseInt(*to, 10, 64)
			no.At = v
		}
		offsets.Add(no)
	})
	if _, err := adm.CommitOffsets(ctx, *g, offsets); err != nil {
		failf("failed to commit offsets: %v", err)
	}
	// show the new positions
	after, _ := adm.FetchOffsets(ctx, *g)
	type row struct {
		Topic     string `json:"topic"`
		Partition int32  `json:"partition"`
		Offset    int64  `json:"offset"`
	}
	var rows []row
	after.Each(func(o kadm.OffsetResponse) {
		if o.Topic == t {
			rows = append(rows, row{o.Topic, o.Partition, o.At})
		}
	})
	sort.Slice(rows, func(i, j int) bool { return rows[i].Partition < rows[j].Partition })
	b, _ := json.MarshalIndent(map[string]any{"group": *g, "topic": t, "offsets": rows}, "", "  ")
	fmt.Println(string(b))
}

// ---------------------------------------------------------------- admin

func cmdAdmin(args []string) {
	fs := newFlags("admin")
	brokers := brokersArg(fs)
	create := fs.Bool("create", false, "create the topic (-t, -partitions, -replication-factor)")
	del := fs.Bool("delete", false, "delete the topic (-t)")
	partitions := fs.Int("partitions", 1, "partitions when creating")
	rf := fs.Int("replication-factor", 1, "replication factor when creating")
	skipTLS := fs.Bool("tls-skip-verify", false, "skip TLS certificate verification")
	topic := topicArg(fs)
	if err := fs.Parse(args); err != nil {
		os.Exit(2)
	}
	if !*create && !*del {
		failf("need -create or -delete")
	}
	t := mustTopic(*topic)

	ctx := ctxSignal()
	cl := newClient(*brokers, *skipTLS)
	defer cl.Close()
	adm := kadm.NewClient(cl)

	switch {
	case *create:
		res, err := adm.CreateTopic(ctx, int32(*partitions), int16(*rf), nil, t)
		if err != nil {
			failf("create topic failed: %v", err)
		}
		if res.Err != nil {
			failf("create topic failed: %v", res.Err)
		}
		b, _ := json.MarshalIndent(map[string]any{"created": t, "partitions": *partitions, "replication_factor": *rf}, "", "  ")
		fmt.Println(string(b))
	case *del:
		res, err := adm.DeleteTopic(ctx, t)
		if err != nil {
			failf("delete topic failed: %v", err)
		}
		if res.Err != nil {
			failf("delete topic failed: %v", res.Err)
		}
		b, _ := json.MarshalIndent(map[string]any{"deleted": t}, "", "  ")
		fmt.Println(string(b))
	}
}
