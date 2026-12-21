package otlp

import (
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"path"
	"regexp"
	"testing"
	"time"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1logexport "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	v1export "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	v1common "go.opentelemetry.io/proto/otlp/common/v1"
	"google.golang.org/protobuf/proto"

	"github.com/atlassian/gostatsd"
	"github.com/atlassian/gostatsd/internal/fixtures"
	"github.com/atlassian/gostatsd/pkg/transport"
)

type TestingWriter struct {
	tb testing.TB
}

func (tw TestingWriter) Write(p []byte) (int, error) {
	tw.tb.Log(string(p))
	return len(p), nil
}

func TestNewBackend(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name   string
		file   string
		errVal string
	}{
		{
			name:   "Correctly Configured",
			file:   "minimal.toml",
			errVal: "",
		},
		{
			name:   "All configuration options set",
			file:   "all-options.toml",
			errVal: "",
		},
		{
			name:   "No configuration set",
			file:   "empty.toml",
			errVal: "no metrics endpoint defined; no logs endpoint defined",
		},
		{
			name:   "metrics endpoint only",
			file:   "metrics_endpoint_only.toml",
			errVal: "no logs endpoint defined",
		},
		{
			name:   "logs endpoint only",
			file:   "logs_endpoint_only.toml",
			errVal: "no metrics endpoint defined",
		},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			logger := fixtures.NewTestLogger(t)

			v := viper.New()
			v.SetConfigFile(path.Join("testdata", tc.file))
			require.NoError(t, v.ReadInConfig(), "Must not error reading config")

			bk, err := NewClientFromViper(
				v,
				logger,
				transport.NewTransportPool(
					logger,
					v,
				),
			)
			if tc.errVal != "" {
				assert.Nil(t, bk, "Must have a nil backend returned")
				assert.EqualError(t, err, tc.errVal, "Must match the expected error")
			} else {
				assert.NotNil(t, bk, "Must not return a nil backend")
				assert.NoError(t, err, "Must not return an error")
			}
		})
	}
}

func TestBackendSendAsyncMetrics(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name             string
		enableHistograms bool
		mm               *gostatsd.MetricMap
		handler          http.HandlerFunc
		validate         func(t *testing.T) func(errs []error)
	}{
		{
			name: "trivial example",
			mm:   gostatsd.NewMetricMap(false),
			handler: func(w http.ResponseWriter, r *http.Request) {
				// Do nothing
			},
			validate: func(t *testing.T) func(errs []error) {
				return func(errs []error) {
					assert.Len(t, errs, 0, "Must not returned any error")
				}
			},
		},
		{
			name: "Failed non compliant resposne",
			mm:   gostatsd.NewMetricMap(false),
			handler: func(w http.ResponseWriter, r *http.Request) {
				http.Error(w, "invalid data", http.StatusBadGateway)
			},
			validate: func(t *testing.T) func(errs []error) {
				return func(errs []error) {
					if !assert.Len(t, errs, 1, "Must have one error") {
						return
					}
					assert.ErrorIs(t, errs[0], proto.Error, "Must match the expected error")
				}
			},
		},
		{
			name: "Dropped data",
			mm:   gostatsd.NewMetricMap(false),
			handler: func(w http.ResponseWriter, r *http.Request) {
				resp := v1export.ExportMetricsServiceResponse{
					PartialSuccess: &v1export.ExportMetricsPartialSuccess{
						ErrorMessage:       "Failed to find auth token",
						RejectedDataPoints: 100,
					},
				}
				buf, err := proto.Marshal(&resp)
				require.NoError(t, err, "Must not fail to marshal values")
				w.Write(buf)
				w.WriteHeader(http.StatusBadRequest)
			},
			validate: func(t *testing.T) func(errs []error) {
				return func(errs []error) {
					if !assert.Len(t, errs, 2, "Must have one error") {
						return
					}
					assert.EqualError(t, errs[0], "dataloss: dropped 100 metrics")
					assert.EqualError(t, errs[1], "failed to send metrics: Failed to find auth token")
				}
			},
		},
		{
			name: "valid metric data",
			mm: func() *gostatsd.MetricMap {
				mm := gostatsd.NewMetricMap(false)
				mm.Receive(&gostatsd.Metric{
					Name:      "my-metric",
					Values:    []float64{100.0},
					Rate:      1,
					Tags:      gostatsd.Tags{"service.name:my-awesome-service"},
					Timestamp: gostatsd.Nanotime(time.Unix(100, 0).UnixNano()),
					Type:      gostatsd.COUNTER,
				})
				mm.Receive(&gostatsd.Metric{
					Name:      "my-metric",
					Values:    []float64{100.0},
					Rate:      1,
					Tags:      gostatsd.Tags{"service.name:my-awesome-service"},
					Timestamp: gostatsd.Nanotime(time.Unix(100, 0).UnixNano()),
					Type:      gostatsd.GAUGE,
				})
				mm.Receive(&gostatsd.Metric{
					Name:      "my-metric",
					Values:    []float64{100.0},
					Rate:      1,
					Tags:      gostatsd.Tags{"service.name:my-awesome-service"},
					Timestamp: gostatsd.Nanotime(time.Unix(100, 0).UnixNano()),
					Type:      gostatsd.SET,
				})
				mm.Receive(&gostatsd.Metric{
					Name:      "my-metric",
					Values:    []float64{100.0},
					Rate:      1,
					Tags:      gostatsd.Tags{"service.name:my-awesome-service"},
					Timestamp: gostatsd.Nanotime(time.Unix(100, 0).UnixNano()),
					Type:      gostatsd.TIMER,
				})
				return mm
			}(),
			handler: func(w http.ResponseWriter, r *http.Request) {
				// Do nothing
			},
			validate: func(t *testing.T) func(errs []error) {
				return func(errs []error) {
					if !assert.Len(t, errs, 0, "Must not error") {
						return
					}
				}
			},
		},
		{
			name: "validate counter metric data",
			mm: func() *gostatsd.MetricMap {
				mm := gostatsd.NewMetricMap(false)
				mm.Receive(&gostatsd.Metric{
					Name:   "my-metric",
					Values: []float64{100},
					Rate:   1,
					Type:   gostatsd.COUNTER,
				})
				mm.Counters.Each(func(name, tagsKey string, c gostatsd.Counter) {
					c.PerSecond = 10
					mm.Counters[name][tagsKey] = c
				})
				return mm
			}(),
			handler: func(_ http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				assert.NoError(t, err, "Must not error reading body")
				assert.NotEmpty(t, body, "Must not have an empty body")

				req := &v1export.ExportMetricsServiceRequest{}
				err = proto.Unmarshal(body, req)
				assert.NoError(t, err, "Must not error unmarshalling body")

				ms := req.GetResourceMetrics()[0].GetScopeMetrics()[0].GetMetrics()
				dpRate := ms[0].GetGauge().DataPoints[0]
				assert.Equal(t, 10.0, dpRate.GetAsDouble())

				dpCount := ms[1].GetSum().DataPoints[0]
				assert.Equal(t, int64(100), dpCount.GetAsInt())
			},
			validate: func(t *testing.T) func(errs []error) {
				return func(errs []error) {
					if !assert.Len(t, errs, 0, "Must not error") {
						return
					}
				}
			},
		},
		{
			name: "validate metric data with gauge conversion",
			mm: func() *gostatsd.MetricMap {
				mm := gostatsd.NewMetricMap(false)
				mm.Receive(&gostatsd.Metric{
					Name:   "my-metric",
					Values: []float64{100.0},
					Rate:   1,
					Type:   gostatsd.TIMER,
				})
				mm.Timers.Each(func(name, tagsKey string, t gostatsd.Timer) {
					t.Histogram = map[gostatsd.HistogramThreshold]int{
						gostatsd.HistogramThreshold(math.Inf(1)): 1,
						500:                                      1,
					}
					mm.Timers[name][tagsKey] = t
				})
				return mm
			}(),
			handler: func(_ http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				assert.NoError(t, err, "Must not error reading body")
				assert.NotEmpty(t, body, "Must not have an empty body")

				req := &v1export.ExportMetricsServiceRequest{}
				err = proto.Unmarshal(body, req)
				assert.NoError(t, err, "Must not error unmarshalling body")

				ms := req.GetResourceMetrics()[0].GetScopeMetrics()[0].GetMetrics()
				dp1 := ms[0].GetGauge().DataPoints[0]
				dp2 := ms[1].GetGauge().DataPoints[0]

				assert.Equal(t, 1.0, dp1.GetAsDouble())
				assert.Equal(t, "le", dp1.GetAttributes()[0].Key)
				assert.Equal(t, "le", dp1.GetAttributes()[0].Key)
				assert.True(t, func() bool {
					dp1LeTagValue := dp1.GetAttributes()[0].GetValue().GetStringValue()
					dp2LeTagValue := dp2.GetAttributes()[0].GetValue().GetStringValue()

					// we're not sure in which order the bucket tag will be put into each metrics
					return dp1LeTagValue == "500" && dp2LeTagValue == "+Inf" || dp1LeTagValue == "+Inf" && dp2LeTagValue == "500"
				}())
			},
			validate: func(t *testing.T) func(errs []error) {
				return func(errs []error) {
					if !assert.Len(t, errs, 0, "Must not error") {
						return
					}
				}
			},
		},
		{
			name: "valid metric data with source",
			mm: func() *gostatsd.MetricMap {
				mm := gostatsd.NewMetricMap(false)
				mm.Receive(&gostatsd.Metric{
					Name:      "my-metric",
					Values:    []float64{100.0},
					Rate:      1,
					Tags:      gostatsd.Tags{"service.name:my-awesome-service"},
					Timestamp: gostatsd.Nanotime(time.Unix(100, 0).UnixNano()),
					Type:      gostatsd.COUNTER,
					Source:    "fake-source",
				})
				return mm
			}(),
			handler: func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				assert.NoError(t, err, "Must not error reading body")
				assert.NotEmpty(t, body, "Must not have an empty body")

				req := &v1export.ExportMetricsServiceRequest{}
				err = proto.Unmarshal(body, req)
				assert.NoError(t, err, "Must not error unmarshalling body")

				ms := req.GetResourceMetrics()[0].GetScopeMetrics()[0].GetMetrics()
				dpCountAttrs := ms[1].GetSum().DataPoints[0].GetAttributes()
				for _, attr := range dpCountAttrs {
					if attr.Key == "host" {
						assert.Equal(t, "fake-source", attr.Value.GetStringValue())
						return
					}

					assert.Fail(t, "host attribute not found")
				}
			},
			enableHistograms: false,
			validate: func(t *testing.T) func(errs []error) {
				return func(errs []error) {
					if !assert.Len(t, errs, 0, "Must not error") {
						return
					}
				}
			},
		},
		{
			name: "valid metric data without source",
			mm: func() *gostatsd.MetricMap {
				mm := gostatsd.NewMetricMap(false)
				mm.Receive(&gostatsd.Metric{
					Name:      "my-metric",
					Values:    []float64{100.0},
					Rate:      1,
					Tags:      gostatsd.Tags{"service.name:my-awesome-service"},
					Timestamp: gostatsd.Nanotime(time.Unix(100, 0).UnixNano()),
					Type:      gostatsd.COUNTER,
				})
				return mm
			}(),
			handler: func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				assert.NoError(t, err, "Must not error reading body")
				assert.NotEmpty(t, body, "Must not have an empty body")

				req := &v1export.ExportMetricsServiceRequest{}
				err = proto.Unmarshal(body, req)
				assert.NoError(t, err, "Must not error unmarshalling body")

				ms := req.GetResourceMetrics()[0].GetScopeMetrics()[0].GetMetrics()
				dpCountAttrs := ms[1].GetSum().DataPoints[0].GetAttributes()
				for _, attr := range dpCountAttrs {
					if attr.Key == "host" {
						assert.Error(t, fmt.Errorf("source attribute not found"))
						return
					}
				}
			},
			enableHistograms: false,
			validate: func(t *testing.T) func(errs []error) {
				return func(errs []error) {
					if !assert.Len(t, errs, 0, "Must not error") {
						return
					}
				}
			},
		},
		{
			name: "valid metric data with histogram conversion",
			mm: func() *gostatsd.MetricMap {
				mm := gostatsd.NewMetricMap(false)
				mm.Receive(&gostatsd.Metric{
					Name:      "my-metric",
					Values:    []float64{100.0},
					Rate:      1,
					Tags:      gostatsd.Tags{"service.name:my-awesome-service"},
					Timestamp: gostatsd.Nanotime(time.Unix(100, 0).UnixNano()),
					Type:      gostatsd.COUNTER,
				})
				mm.Receive(&gostatsd.Metric{
					Name:      "my-metric",
					Values:    []float64{100.0},
					Rate:      1,
					Tags:      gostatsd.Tags{"service.name:my-awesome-service"},
					Timestamp: gostatsd.Nanotime(time.Unix(100, 0).UnixNano()),
					Type:      gostatsd.GAUGE,
				})
				mm.Receive(&gostatsd.Metric{
					Name:      "my-metric",
					Values:    []float64{100.0},
					Rate:      1,
					Tags:      gostatsd.Tags{"service.name:my-awesome-service"},
					Timestamp: gostatsd.Nanotime(time.Unix(100, 0).UnixNano()),
					Type:      gostatsd.SET,
				})
				mm.Receive(&gostatsd.Metric{
					Name:      "my-metric",
					Values:    []float64{100.0},
					Rate:      1,
					Tags:      gostatsd.Tags{"service.name:my-awesome-service"},
					Timestamp: gostatsd.Nanotime(time.Unix(100, 0).UnixNano()),
					Type:      gostatsd.TIMER,
				})
				return mm
			}(),
			handler: func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				assert.NoError(t, err, "Must not error reading body")
				assert.NotEmpty(t, body, "Must not have an empty body")
			},
			enableHistograms: true,
			validate: func(t *testing.T) func(errs []error) {
				return func(errs []error) {
					if !assert.Len(t, errs, 0, "Must not error") {
						return
					}
				}
			},
		},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			s := httptest.NewServer(tc.handler)
			t.Cleanup(s.Close)

			v := viper.New()
			v.Set("otlp.metrics_endpoint", fmt.Sprintf("%s/%s", s.URL, "v1/metrics"))
			v.Set("otlp.logs_endpoint", fmt.Sprintf("%s/%s", s.URL, "v1/logs"))
			v.Set("otlp.compress_payload", false)
			if tc.enableHistograms {
				v.Set("otlp.conversion", ConversionAsHistogram)
			}

			logger := fixtures.NewTestLogger(t)

			b, err := NewClientFromViper(
				v,
				logger,
				transport.NewTransportPool(logger, v),
			)
			require.NoError(t, err, "Must not error creating backend")

			b.SendMetricsAsync(context.Background(), tc.mm, tc.validate(t))
		})
	}
}

func TestRetryReplaysMetricPayload(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		compress bool
		encoding string
	}{
		{name: "plain"},
		{name: "gzip", compress: true, encoding: "gzip"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bodies := make(chan []byte, 2)
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				assert.NoError(t, err)
				assert.Equal(t, tc.encoding, r.Header.Get("Content-Encoding"))
				bodies <- body
				if len(bodies) == 1 {
					// Force a new connection so the transport cannot mask a
					// consumed body by retrying a stale keep-alive connection.
					w.Header().Set("Connection", "close")
					w.WriteHeader(http.StatusServiceUnavailable)
				}
			}))
			t.Cleanup(s.Close)

			v := viper.New()
			v.Set("otlp.metrics_endpoint", s.URL+"/v1/metrics")
			v.Set("otlp.logs_endpoint", s.URL+"/v1/logs")
			v.Set("otlp.max_retries", 1)
			v.Set("otlp.compress_payload", tc.compress)
			logger := fixtures.NewTestLogger(t)
			b, err := NewClientFromViper(v, logger, transport.NewTransportPool(logger, v))
			require.NoError(t, err)

			mm := gostatsd.NewMetricMap(false)
			mm.Receive(&gostatsd.Metric{Name: "requests", Type: gostatsd.COUNTER, Values: []float64{42}, Rate: 1})
			b.SendMetricsAsync(context.Background(), mm, func(errs []error) {
				assert.Empty(t, errs)
			})

			require.Len(t, bodies, 2)
			first := <-bodies
			require.NotEmpty(t, first)
			assert.Equal(t, first, <-bodies)
		})
	}
}

func TestRetrySendMetrics(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                 string
		numUntilSuccess      int
		maxRetries           int
		maxRequestElapseTime string
		wantAttempts         int
		approxAttempts       bool // because of randomness of the retry interval
		numErrs              int
	}{
		{
			name:            "should retry sending metrics if it fails for the first time",
			numUntilSuccess: 2,
			maxRetries:      3,
			wantAttempts:    2,
			numErrs:         0,
		},
		{
			name:            "should give up if it still fails when reach the maximum number of retries",
			numUntilSuccess: 5,
			maxRetries:      3,
			wantAttempts:    4,
			numErrs:         1,
		},
		{
			name:            "should not retry if it succeeds at the first time",
			numUntilSuccess: 1,
			maxRetries:      3,
			wantAttempts:    1,
			numErrs:         0,
		},
		{
			name:            "should not retry if maxRetries is 0",
			numUntilSuccess: 5,
			maxRetries:      0,
			wantAttempts:    1,
			numErrs:         1,
		},
		{
			name:                 "should not retry if maxRetries reached",
			numUntilSuccess:      5,
			maxRetries:           3,
			maxRequestElapseTime: "100s",
			wantAttempts:         4,
			numErrs:              1,
		},
		{
			name:                 "should stop retry if maxRequestElapseTime reached",
			numUntilSuccess:      5,
			maxRetries:           100,
			maxRequestElapseTime: "1s",
			wantAttempts:         3,
			approxAttempts:       true,
			numErrs:              1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			attempts := 0
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				attempts++
				if attempts < tc.numUntilSuccess {
					http.Error(w, "im dead", http.StatusServiceUnavailable)
					return
				}
				w.WriteHeader(http.StatusOK)
			}))
			t.Cleanup(s.Close)

			v := viper.New()
			v.Set("otlp.metrics_endpoint", fmt.Sprintf("%s/%s", s.URL, "v1/metrics"))
			v.Set("otlp.logs_endpoint", fmt.Sprintf("%s/%s", s.URL, "v1/logs"))
			v.Set("otlp.max_retries", tc.maxRetries)
			if tc.maxRequestElapseTime != "" {
				v.Set("otlp.max_request_elapsed_time", tc.maxRequestElapseTime)
			}

			logger := fixtures.NewTestLogger(t)

			b, err := NewClientFromViper(
				v,
				logger,
				transport.NewTransportPool(logger, v),
			)
			require.NoError(t, err, "Must not error creating backend")

			b.SendMetricsAsync(context.Background(), gostatsd.NewMetricMap(false), func(errs []error) {
				assert.Equal(t, tc.numErrs, len(errs))
				if tc.approxAttempts {
					assert.InDelta(t, tc.wantAttempts, attempts, 1, "Must retry sending metrics")
				} else {
					assert.Equal(t, tc.wantAttempts, attempts, "Must retry sending metrics")
				}

			})
		})
	}
}

func TestSendEvent(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		handler   http.HandlerFunc
		event     *gostatsd.Event
		configMap map[string]string
		wantErr   assert.ErrorAssertionFunc
	}{
		{
			name: "should send event as log with attributes",
			handler: func(w http.ResponseWriter, r *http.Request) {
				path := r.URL.Path
				switch {
				case regexp.MustCompile(`^/v1/logs$`).MatchString(path):
					body, err := io.ReadAll(r.Body)
					assert.NoError(t, err, "Must not error reading body")
					assert.NotEmpty(t, body, "Must not have an empty body")

					req := &v1logexport.ExportLogsServiceRequest{}
					err = proto.Unmarshal(body, req)
					assert.NoError(t, err, "Must not error unmarshalling body")

					record := req.ResourceLogs[0].ScopeLogs[0].LogRecords[0]

					assert.Equal(t, &v1common.AnyValue_StringValue{StringValue: "test title"}, findAttrByKey(record.Attributes, "title"))
					assert.Equal(t, &v1common.AnyValue_StringValue{StringValue: "test text"}, findAttrByKey(record.Attributes, "text"))
				case regexp.MustCompile(`^/v1/metrics$`).MatchString(path):
				default:
					http.NotFoundHandler().ServeHTTP(w, r)
				}
			},
			event: &gostatsd.Event{
				Title: "test title",
				Text:  "test text",
				Tags:  gostatsd.Tags{"service.name:my-awesome-service"},
			},
			wantErr: assert.NoError,
		},
		{
			name: "should return error when server returns non 2XX status code",
			handler: func(w http.ResponseWriter, r *http.Request) {
				http.Error(w, "im dead", http.StatusServiceUnavailable)
			},
			event:   &gostatsd.Event{},
			wantErr: assert.Error,
		},
		{
			name:    "should return error when there is no event to send",
			handler: func(w http.ResponseWriter, r *http.Request) {},
			event:   nil,
			wantErr: assert.Error,
		},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			s := httptest.NewServer(tc.handler)
			t.Cleanup(s.Close)

			v := viper.New()
			v.Set("otlp.metrics_endpoint", fmt.Sprintf("%s/%s", s.URL, "v1/metrics"))
			v.Set("otlp.logs_endpoint", fmt.Sprintf("%s/%s", s.URL, "v1/logs"))
			for k, vv := range tc.configMap {
				v.Set(k, vv)
			}

			logger := fixtures.NewTestLogger(t)

			b, err := NewClientFromViper(
				v,
				logger,
				transport.NewTransportPool(logger, v),
			)
			require.NoError(t, err, "Must not error creating backend")

			tc.wantErr(t, b.SendEvent(context.Background(), tc.event))
		})
	}
}

func findAttrByKey(attributes []*v1common.KeyValue, s string) any {
	for _, attr := range attributes {
		if attr.Key == s {
			return attr.Value.GetValue()
		}
	}
	return nil
}
