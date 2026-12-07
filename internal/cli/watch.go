/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package cli

import (
	"context"
	"time"

	"k8s.io/apimachinery/pkg/watch"
)

// watchOrPoll monitors cluster state primarily via Kubernetes Watch streams to
// eliminate GET polling storms, falling back transparently to pollUntil if
// watch is unsupported or unavailable.
//
// check inspects the current state and optionally returns a resourceVersion for
// starting the next watch; onEvent processes streaming watch events and signals
// completion.
func watchOrPoll(
	ctx context.Context,
	interval time.Duration,
	check func(context.Context) (done bool, rv string, err error),
	startWatch func(context.Context, string) (watch.Interface, error),
	onEvent func(watch.Event) (done bool, err error),
) error {
	for {
		done, rv, err := check(ctx)
		if err != nil || done {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}

		var w watch.Interface
		if startWatch != nil {
			w, err = startWatch(ctx, rv)
			if err != nil {
				w = nil
			}
		}
		if w == nil {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(interval):
			}
			return pollUntil(ctx, interval, func(pollCtx context.Context) (bool, error) {
				d, _, checkErr := check(pollCtx)
				return d, checkErr
			})
		}

		reopen, watchErr := consumeWatch(ctx, w, onEvent)
		w.Stop()
		if watchErr != nil || !reopen {
			return watchErr
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(min(interval, 200*time.Millisecond)):
		}
	}
}

func consumeWatch(
	ctx context.Context,
	w watch.Interface,
	onEvent func(watch.Event) (bool, error),
) (reopen bool, err error) {
	ch := w.ResultChan()
	for {
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case ev, ok := <-ch:
			if !ok {
				return true, nil
			}
			if ev.Type == "" || ev.Type == watch.Error {
				return true, nil
			}
			if ev.Type == watch.Bookmark {
				continue
			}
			done, err := onEvent(ev)
			if err != nil {
				return false, err
			}
			if done {
				return false, nil
			}
		}
	}
}
