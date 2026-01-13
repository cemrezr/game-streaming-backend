package pipeline

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"pulsestream/internal/event"
	"pulsestream/internal/metrics"
	"pulsestream/internal/pubsub"
	"pulsestream/internal/storage"
	"pulsestream/internal/tracing"
)

type Pipeline struct {
	ctx    context.Context
	cancel context.CancelFunc

	ingestCh chan event.RawEvent

	store storage.ObjectStore
	hub   *pubsub.Hub

	mu          sync.RWMutex
	workers     map[string]*matchWorker
	workerTTL   time.Duration
	evictTicker *time.Ticker

	wg sync.WaitGroup
}

type Config struct {
	IngestBufferSize int
	WorkerBufferSize int
	WorkerTTL        time.Duration
}

func NewPipeline(parentCtx context.Context, cfg Config, store storage.ObjectStore, hub *pubsub.Hub) *Pipeline {
	ctx, cancel := context.WithCancel(parentCtx)

	if cfg.IngestBufferSize <= 0 {
		cfg.IngestBufferSize = 1024
	}
	if cfg.WorkerBufferSize <= 0 {
		cfg.WorkerBufferSize = 256
	}

	p := &Pipeline{
		ctx:       ctx,
		cancel:    cancel,
		ingestCh:  make(chan event.RawEvent, cfg.IngestBufferSize),
		store:     store,
		hub:       hub,
		workers:   make(map[string]*matchWorker),
		workerTTL: cfg.WorkerTTL,
	}

	p.wg.Add(1)
	go p.runDispatcher(cfg.WorkerBufferSize)

	if p.workerTTL > 0 {
		p.startWorkerEviction()
	}

	return p
}

func (p *Pipeline) Ingest(batch []event.RawEvent) error {
	var dropped int
	for _, re := range batch {
		select {
		case p.ingestCh <- re:
		case <-p.ctx.Done():
			return fmt.Errorf("pipeline shutting down")
		default:
			dropped++
			metrics.EventsDroppedAtIngest.WithLabelValues(re.MatchID).Inc()
		}
	}

	if dropped > 0 {
		return fmt.Errorf("ingest channel full, dropped %d events", dropped)
	}
	return nil
}

func (p *Pipeline) Start() {
}

func (p *Pipeline) Stop(ctx context.Context) {
	if p.evictTicker != nil {
		p.evictTicker.Stop()
	}

	close(p.ingestCh)

	ch := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(ch)
	}()

	select {
	case <-ctx.Done():
		log.Println("pipeline stop timed out")
	case <-ch:
		log.Println("pipeline stopped gracefully")
	}

	p.cancel()
}

func (p *Pipeline) runDispatcher(workerBufferSize int) {
	defer p.wg.Done()
	for {
		select {
		case <-p.ctx.Done():
			for {
				select {
				case re, ok := <-p.ingestCh:
					if !ok {
						p.stopAllWorkers()
						return
					}
					w := p.getOrCreateWorker(re.MatchID, workerBufferSize)
					select {
					case w.in <- re:
					default:
						log.Printf("worker queue full during shutdown for match %s", re.MatchID)
					}
				default:
					p.stopAllWorkers()
					return
				}
			}
		case re, ok := <-p.ingestCh:
			if !ok {
				p.stopAllWorkers()
				return
			}
			w := p.getOrCreateWorker(re.MatchID, workerBufferSize)
			select {
			case w.in <- re:
			case <-p.ctx.Done():
				select {
				case w.in <- re:
				default:
					log.Printf("worker queue full during shutdown for match %s", re.MatchID)
				}
			}
		}
	}
}

func (p *Pipeline) getOrCreateWorker(matchID string, workerBufferSize int) *matchWorker {
	p.mu.RLock()
	if w, ok := p.workers[matchID]; ok {
		p.mu.RUnlock()
		return w
	}
	p.mu.RUnlock()

	p.mu.Lock()
	defer p.mu.Unlock()

	if w, ok := p.workers[matchID]; ok {
		return w
	}

	w := newMatchWorker(p.ctx, matchID, workerBufferSize, p.store, p.hub, &p.wg)
	p.workers[matchID] = w
	return w
}

func (p *Pipeline) stopAllWorkers() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, w := range p.workers {
		w.closeChannel()
	}
}

func (p *Pipeline) startWorkerEviction() {
	p.evictTicker = time.NewTicker(30 * time.Second)
	go func() {
		for {
			select {
			case <-p.evictTicker.C:
				p.evictInactiveWorkers()
			case <-p.ctx.Done():
				return
			}
		}
	}()
}

func (p *Pipeline) evictInactiveWorkers() {
	p.mu.Lock()
	defer p.mu.Unlock()

	now := time.Now()
	for matchID, w := range p.workers {
		w.mu.Lock()
		inactive := now.Sub(w.lastActivity) > p.workerTTL
		w.mu.Unlock()

		if inactive {
			log.Printf("evicting inactive worker for match %s", matchID)
			w.closeChannel()
			delete(p.workers, matchID)
		}
	}
}

type matchWorker struct {
	matchID      string
	in           chan event.RawEvent
	lastActivity time.Time
	mu           sync.Mutex
	closeOnce    sync.Once

	store storage.ObjectStore
	hub   *pubsub.Hub

	wg *sync.WaitGroup
}

func newMatchWorker(
	ctx context.Context,
	matchID string,
	bufferSize int,
	store storage.ObjectStore,
	hub *pubsub.Hub,
	wg *sync.WaitGroup,
) *matchWorker {
	w := &matchWorker{
		matchID:      matchID,
		in:           make(chan event.RawEvent, bufferSize),
		lastActivity: time.Now(),
		store:        store,
		hub:          hub,
		wg:           wg,
	}

	wg.Add(1)
	metrics.ActiveWorkers.Inc()
	go w.run(ctx)

	return w
}

func (w *matchWorker) closeChannel() {
	w.closeOnce.Do(func() {
		close(w.in)
	})
}

func (w *matchWorker) run(ctx context.Context) {
	defer w.wg.Done()
	defer metrics.ActiveWorkers.Dec()

	for {
		select {
		case re, ok := <-w.in:
			if !ok {
				return
			}

			now := time.Now()
			w.mu.Lock()
			w.lastActivity = now
			w.mu.Unlock()

			var span trace.Span
			if tracing.Tracer != nil {
				ctx, span = tracing.StartSpan(ctx, "worker.process")
				span.SetAttributes(
					attribute.String("match_id", w.matchID),
				)
			}

			ev, err := event.BuildEventFromRaw(re, now.UTC())
			if err != nil {
				log.Printf("matchWorker[%s]: failed to build event: %v\n", w.matchID, err)
				if span != nil {
					span.RecordError(err)
					span.End()
				}
				continue
			}

			if err := w.saveEventWithRetry(ctx, ev, 3); err != nil {
				log.Printf("matchWorker[%s]: failed to save event after retries: %v\n", w.matchID, err)
				metrics.StorageErrors.WithLabelValues("save", w.matchID).Inc()
				if span != nil {
					span.RecordError(err)
					span.End()
				}

				w.hub.PublishRealTime(ctx, ev)
				continue
			}

			metrics.EventsProcessed.WithLabelValues(w.matchID).Inc()

			w.hub.PublishRealTime(ctx, ev)

			deliveryLatency := time.Since(ev.ArrivalTimeTime).Seconds()
			metrics.PipelineLatency.WithLabelValues(w.matchID).Observe(deliveryLatency)
			if span != nil {
				span.SetAttributes(attribute.Float64("latency_seconds", deliveryLatency))
				span.End()
			}
		case <-ctx.Done():
			shutdownCtx := context.Background()
			for {
				select {
				case re, ok := <-w.in:
					if !ok {
						return
					}
					shutdownNow := time.Now().UTC()
					ev, err := event.BuildEventFromRaw(re, shutdownNow)
					if err != nil {
						log.Printf("matchWorker[%s]: failed to build event: %v\n", w.matchID, err)
						continue
					}
					if err := w.saveEventWithRetry(shutdownCtx, ev, 3); err != nil {
						log.Printf("matchWorker[%s]: failed to save event during shutdown: %v\n", w.matchID, err)
						metrics.StorageErrors.WithLabelValues("save", w.matchID).Inc()
						continue
					}
					metrics.EventsProcessed.WithLabelValues(w.matchID).Inc()
					w.hub.PublishRealTime(shutdownCtx, ev)
				default:
					return
				}
			}
		}
	}
}

func (w *matchWorker) saveEventWithRetry(ctx context.Context, ev *event.Event, maxRetries int) error {
	var lastErr error
	for i := 0; i < maxRetries; i++ {
		err := w.store.SaveEvent(ctx, ev)
		if err == nil {
			return nil
		}
		lastErr = err

		backoff := time.Duration(i+1) * 10 * time.Millisecond
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return fmt.Errorf("save failed after %d retries: %w", maxRetries, lastErr)
}
