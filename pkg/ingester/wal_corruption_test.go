package ingester

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	gokit_log "github.com/go-kit/log"
	"github.com/grafana/dskit/services"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/prometheus/tsdb/wlog"
	"github.com/prometheus/prometheus/util/compression"
	"github.com/stretchr/testify/require"

	"github.com/grafana/loki/v3/pkg/distributor/writefailures"
	"github.com/grafana/loki/v3/pkg/ingester/client"
	"github.com/grafana/loki/v3/pkg/logproto"
	"github.com/grafana/loki/v3/pkg/logql/syntax"
	"github.com/grafana/loki/v3/pkg/querier/plan"
	loki_runtime "github.com/grafana/loki/v3/pkg/runtime"
	"github.com/grafana/loki/v3/pkg/storage/chunk"
	"github.com/grafana/loki/v3/pkg/util/constants"
	"github.com/grafana/loki/v3/pkg/validation"
)

const walCorruptionTestEntries = 20

// TestIngesterWALCorruptionIsCounted damages the WAL between two ingester runs. Each case checks
// how many entries are recovered and whether the damage shows up in the corruption counter.
func TestIngesterWALCorruptionIsCounted(t *testing.T) {
	for _, tc := range []struct {
		name string
		// segments is the number of ingester runs that write walCorruptionTestEntries each.
		segments int
		// checkpoint writes a checkpoint after the last push.
		checkpoint bool
		// pushAfterCheckpoint writes another batch once the checkpoint is complete.
		pushAfterCheckpoint bool
		// pushAfterDamage writes another batch in a run that started on the damaged files.
		pushAfterDamage bool
		// damage changes the files. ends[i] is the size of segment 0 after push i of the first run.
		damage func(t *testing.T, walDir string, ends []int64)

		expectedEntries    int
		expectedSegment    float64
		expectedCheckpoint float64
	}{
		{
			name:            "intact WAL",
			segments:        1,
			damage:          func(*testing.T, string, []int64) {},
			expectedEntries: 20,
		},
		{
			name:       "intact checkpoint",
			segments:   1,
			checkpoint: true,
			damage:     func(*testing.T, string, []int64) {},

			expectedEntries: 20,
		},
		{
			name:            "two intact segments",
			segments:        2,
			damage:          func(*testing.T, string, []int64) {},
			expectedEntries: 40,
		},
		{
			name:                "intact checkpoint followed by more entries",
			segments:            1,
			checkpoint:          true,
			pushAfterCheckpoint: true,
			damage:              func(*testing.T, string, []int64) {},
			expectedEntries:     40,
		},
		{
			name:            "intact WAL and another run",
			segments:        1,
			pushAfterDamage: true,
			damage:          func(*testing.T, string, []int64) {},
			expectedEntries: 40,
		},
		{
			name:     "undecodable record with a valid checksum",
			segments: 1,
			damage: func(t *testing.T, walDir string, _ []int64) {
				w, err := wlog.NewSize(nil, nil, walDir, walSegmentSize, compression.None)
				require.NoError(t, err)
				require.NoError(t, w.Log([]byte{0xff, 0xff, 0xff}))
				require.NoError(t, w.Close())
			},
			expectedEntries: 20,
			expectedSegment: 1,
		},
		{
			name:     "flipped byte in the middle of a segment",
			segments: 1,
			damage: func(t *testing.T, walDir string, ends []int64) {
				flipByte(t, wlog.SegmentName(walDir, 0), (ends[9]+ends[10])/2)
			},
			expectedEntries: 10,
			expectedSegment: 1,
		},
		{
			name:     "flipped byte in the first of two segments",
			segments: 2,
			damage: func(t *testing.T, walDir string, ends []int64) {
				flipByte(t, wlog.SegmentName(walDir, 0), (ends[9]+ends[10])/2)
			},
			expectedEntries: 10,
			expectedSegment: 1,
		},
		{
			name:     "segment cut in the middle of the last record",
			segments: 1,
			damage: func(t *testing.T, walDir string, ends []int64) {
				require.NoError(t, os.Truncate(wlog.SegmentName(walDir, 0), (ends[18]+ends[19])/2))
			},
			expectedEntries: 19,
			expectedSegment: 1,
		},
		{
			name:       "flipped byte in a checkpoint",
			segments:   1,
			checkpoint: true,
			damage: func(t *testing.T, walDir string, _ []int64) {
				dir, idx, err := lastCheckpoint(walDir)
				require.NoError(t, err)
				require.GreaterOrEqual(t, idx, 0)
				flipByte(t, filepath.Join(dir, "00000000"), 20)
			},
			expectedEntries:    0,
			expectedCheckpoint: 1,
		},
		{
			name:                "flipped byte in a checkpoint followed by more entries",
			segments:            1,
			checkpoint:          true,
			pushAfterCheckpoint: true,
			damage: func(t *testing.T, walDir string, _ []int64) {
				dir, idx, err := lastCheckpoint(walDir)
				require.NoError(t, err)
				require.GreaterOrEqual(t, idx, 0)
				flipByte(t, filepath.Join(dir, "00000000"), 20)
			},
			expectedEntries:    0,
			expectedSegment:    1,
			expectedCheckpoint: 1,
		},
		{
			name:            "segment cut in the last record and another run",
			segments:        1,
			pushAfterDamage: true,
			damage: func(t *testing.T, walDir string, ends []int64) {
				require.NoError(t, os.Truncate(wlog.SegmentName(walDir, 0), (ends[18]+ends[19])/2))
			},
			expectedEntries: 19,
			expectedSegment: 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			walDir := t.TempDir()
			ctx := user.InjectOrgID(context.Background(), "test")
			start := time.Now().Add(-10 * time.Minute).Truncate(time.Second)

			written := 0
			push := func(i *Ingester) {
				_, err := i.Push(ctx, &logproto.PushRequest{Streams: []logproto.Stream{{
					Labels:  `{foo="bar"}`,
					Entries: []logproto.Entry{{Timestamp: start.Add(time.Duration(written) * time.Second), Line: fmt.Sprintf("line %d", written)}},
				}}})
				require.NoError(t, err)
				written++
			}

			var ends []int64
			for segment := 0; segment < tc.segments; segment++ {
				i := startWALTestIngester(t, walDir)
				for n := 0; n < walCorruptionTestEntries; n++ {
					push(i)
					if segment == 0 {
						fi, err := os.Stat(wlog.SegmentName(walDir, 0))
						require.NoError(t, err)
						ends = append(ends, fi.Size())
					}
				}
				if tc.checkpoint {
					writeTestCheckpoint(t, i)
				}
				if tc.pushAfterCheckpoint {
					for n := 0; n < walCorruptionTestEntries; n++ {
						push(i)
					}
				}
				require.NoError(t, services.StopAndAwaitTerminated(context.Background(), i))
			}
			// Every push must have reached the file, otherwise the offsets mean nothing.
			for n := 1; n < len(ends); n++ {
				require.Greater(t, ends[n], ends[n-1])
			}

			tc.damage(t, walDir, ends)

			if tc.pushAfterDamage {
				i := startWALTestIngester(t, walDir)
				for n := 0; n < walCorruptionTestEntries; n++ {
					push(i)
				}
				require.NoError(t, services.StopAndAwaitTerminated(context.Background(), i))
			}

			i := startWALTestIngester(t, walDir)
			defer services.StopAndAwaitTerminated(context.Background(), i) //nolint:errcheck

			entries := countWALTestEntries(ctx, t, i, start)
			segment := testutil.ToFloat64(i.metrics.walCorruptionsTotal.WithLabelValues(walTypeSegment))
			checkpoint := testutil.ToFloat64(i.metrics.walCorruptionsTotal.WithLabelValues(walTypeCheckpoint))
			t.Logf("written=%d recovered=%d corruptions{segment}=%v corruptions{checkpoint}=%v",
				written, entries, segment, checkpoint)

			require.Equal(t, tc.expectedEntries, entries, "recovered entries")
			require.Equal(t, tc.expectedSegment, segment, "segment corruptions")
			require.Equal(t, tc.expectedCheckpoint, checkpoint, "checkpoint corruptions")
		})
	}
}

func startWALTestIngester(t *testing.T, walDir string) *Ingester {
	t.Helper()

	cfg := defaultIngesterTestConfigWithWAL(t, walDir)
	cfg.WAL.CheckpointDuration = time.Hour // checkpoint only when the test asks for it

	limits, err := validation.NewOverrides(defaultLimitsTestConfig(), nil)
	require.NoError(t, err)

	i, err := New(cfg, client.Config{}, &mockStore{chunks: map[string][]chunk.Chunk{}}, limits, loki_runtime.DefaultTenantConfigs(), nil, writefailures.Cfg{}, constants.Loki, gokit_log.NewNopLogger(), nil, mockReadRingWithOneActiveIngester(), nil)
	require.NoError(t, err)
	require.NoError(t, services.StartAndAwaitRunning(context.Background(), i))
	return i
}

func writeTestCheckpoint(t testing.TB, i *Ingester) {
	t.Helper()

	w := i.wal.(*walWrapper).checkpointWriter()
	noop, err := w.Advance()
	require.NoError(t, err)
	require.False(t, noop)

	iter := newStreamsIterator(i)
	for iter.Next() {
		require.NoError(t, w.Write(iter.Stream()))
	}
	require.NoError(t, iter.Error())
	require.NoError(t, w.Close(false))
}

func countWALTestEntries(ctx context.Context, t testing.TB, i *Ingester, start time.Time) int {
	t.Helper()

	result := mockQuerierServer{ctx: ctx}
	require.NoError(t, i.Query(&logproto.QueryRequest{
		Selector: `{foo="bar"}`,
		Limit:    1000,
		Start:    start.Add(-time.Second),
		End:      start.Add(time.Hour),
		Plan:     &plan.QueryPlan{AST: syntax.MustParseExpr(`{foo="bar"}`)},
	}, &result))

	var entries int
	for _, resp := range result.resps {
		for _, s := range resp.Streams {
			entries += len(s.Entries)
		}
	}
	return entries
}

func flipByte(t testing.TB, path string, offset int64) {
	t.Helper()

	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Less(t, offset, int64(len(data)))
	data[offset] ^= 0xff
	require.NoError(t, os.WriteFile(path, data, 0o600))
}

// TestRecoverWALReturnsReaderError is the smallest form of the same check.
func TestRecoverWALReturnsReaderError(t *testing.T) {
	dir := t.TempDir()
	w, err := wlog.NewSize(nil, nil, dir, walSegmentSize, compression.None)
	require.NoError(t, err)
	require.NoError(t, w.Log([]byte("record")))
	require.NoError(t, w.Close())
	flipByte(t, wlog.SegmentName(dir, 0), 7) // first byte after the record header

	segments, err := wlog.NewSegmentsReader(dir)
	require.NoError(t, err)
	defer segments.Close()

	require.ErrorContains(t, RecoverWAL(context.Background(), wlog.NewReader(segments), NewMemRecoverer()), "unexpected checksum")
}
